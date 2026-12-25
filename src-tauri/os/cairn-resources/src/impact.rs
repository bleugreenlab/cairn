use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use cairn_codec::objects::{ObjectReadLimits, ObjectStore};
use cairn_common::adjustment::{self, Adjustment};
use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::projects::impact::{self, ImpactView};
use cairn_core_base::run_context::project_id_by_key;
use cairn_core_base::storage::LocalDb;
use cairn_impact::{
    changed_symbols, preflight, BranchChange, Finding, Impact, ImpactProfile, ImpactRequest,
    ImpactedFile, Preflight, Reason, ReasonKind, MAX_CONTEXT_FILES, MAX_SEED_SYMBOLS,
};
use cairn_uri::{
    build_issue_uri, build_node_artifact_uri_named, build_project_skill_uri,
    build_project_tenet_uri, CairnResource,
};
use serde::Serialize;

use super::common::{find_node_job, read_resource, NodeCoordinate};
use super::vcs::{resolve_caller, resolve_from, resolve_named};

const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 100;
const SEEDS_SHOWN: usize = 10;
const HISTORY_LIMIT: Duration = Duration::from_secs(30);
const MAX_INSTITUTIONAL: usize = 30;
const ISSUE_LOOKBACK: i64 = 365 * 86_400;

#[derive(Debug, PartialEq, Eq)]
struct ImpactQuery {
    profile: ImpactProfile,
    files: Option<Vec<String>>,
    symbols: Vec<String>,
    to: Option<String>,
    limit: usize,
    json: bool,
    adjustments: Vec<Adjustment>,
}

fn parse_query(params: &[QueryParam], accepts_to: bool) -> Result<ImpactQuery, String> {
    let mut query = ImpactQuery {
        profile: ImpactProfile::Check,
        files: None,
        symbols: Vec::new(),
        to: None,
        limit: DEFAULT_LIMIT,
        json: false,
        adjustments: Vec::new(),
    };
    for param in params {
        let value = param.value.trim();
        match param.key.as_str() {
            "files" => {
                let files: Vec<String> = value
                    .split(',')
                    .map(|path| {
                        let path = path.trim();
                        let path = path.strip_prefix("file:").unwrap_or(path);
                        path.strip_prefix("./").unwrap_or(path).to_string()
                    })
                    .filter(|path| !path.is_empty())
                    .collect();
                if files.is_empty() {
                    return Err("files= needs at least one repository path".to_string());
                }
                query.files = Some(files);
            }
            "symbols" => {
                let names: Vec<_> = value
                    .split(',')
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .take(MAX_SEED_SYMBOLS + 1)
                    .collect();
                if names.len() > MAX_SEED_SYMBOLS {
                    return Err(format!(
                        "symbols= accepts at most {MAX_SEED_SYMBOLS} identifiers"
                    ));
                }
                if names.is_empty() || names.iter().any(|name| {
                    name.len() > 96 || !name.starts_with(|ch: char| ch.is_alphabetic() || ch == '_')
                        || !name.chars().all(|ch| ch.is_alphanumeric() || ch == '_')
                }) {
                    return Err("symbols= needs comma-separated identifiers".into());
                }
                query.symbols = names.into_iter().map(str::to_owned).collect();
            }
            "to" | "branch" if accepts_to => {
                if value.is_empty() {
                    return Err(format!("{}= needs a revision", param.key));
                }
                if let Some(named) = &query.to {
                    return Err(format!(
                        "impact was given two revisions, `{named}` and `{value}`; `branch` means \
                         `to` here. Keep one."
                    ));
                }
                if param.key == "branch" {
                    query.adjustments.push(Adjustment::new(
                        "?branch",
                        format!("`branch={value}`"),
                        format!("`to={value}`"),
                        "impact names the revision it reads `to`",
                    ));
                }
                query.to = Some(value.to_string());
            }
            "to" | "branch" => {
                return Err(format!(
                    "A node's impact always reads its own branch, so {}= does not apply. For \
                     another revision read cairn:@/impact?to={value}.",
                    param.key
                ))
            }
            "from" => {
                return Err(
                    "impact compares a revision with where it forked from the default branch, so \
                     from= does not apply. To rank from chosen files, name them with files=PATH,PATH."
                        .to_string(),
                )
            }
            "profile" => {
                query.profile = match value {
                    "check" => ImpactProfile::Check,
                    "explore" => ImpactProfile::Explore,
                    _ => return Err(format!("Invalid profile '{value}'. Expected check or explore.")),
                };
            }
            "limit" => {
                query.limit = value
                    .parse()
                    .ok()
                    .filter(|limit| (1..=MAX_LIMIT).contains(limit))
                    .ok_or_else(|| format!("limit must be between 1 and {MAX_LIMIT}"))?;
            }
            "format" if value == "json" => query.json = true,
            "format" => return Err(format!("Invalid format '{value}'. Expected json.")),
            other => {
                let accepted = if accepts_to {
                    "files, symbols, to, profile, limit, format"
                } else {
                    "files, symbols, profile, limit, format"
                };
                return Err(format!(
                    "Unsupported query parameter '{other}' for impact; accepted: {accepted}"
                ));
            }
        }
    }
    Ok(query)
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

struct Change {
    store: ObjectStore,
    label: String,
    base: String,
    tip: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    profile: ImpactProfile,
    #[serde(skip)]
    deleted: BTreeSet<String>,
    #[serde(skip)]
    context_symbols: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    symbols: Vec<RankedSymbol>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    institutional: Vec<InstitutionalHit>,
    tenet_partial: bool,
    graph_commit: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    newer_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    change: Option<ChangeRange>,
    seeds: Vec<String>,
    not_found: Vec<String>,
    not_in_change: Vec<String>,
    unreadable: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    excluded: Vec<String>,
    truncated: bool,
    files: Vec<ImpactedFile>,
    preflight: Option<Preflight>,
}

#[derive(Debug, Serialize)]
struct RankedSymbol {
    name: String,
    uri: String,
    score: f64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct InstitutionalHit {
    uri: String,
    score: f64,
    reason: Reason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pull_request: Option<PullRequest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<String>,
}

#[derive(Debug, Serialize)]
struct PullRequest {
    number: i64,
    url: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChangeRange {
    label: String,
    base: String,
    tip: String,
}

pub(super) async fn read_project_impact(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    project: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let query = parse_query(params, true)?;
    let project_id = project_id_by_key(db, project).await?;
    let change = if query.to.is_none() && (query.files.is_some() || !query.symbols.is_empty()) {
        None
    } else {
        Some(project_change(orch, request, project, &project_id, query.to.as_deref()).await?)
    };
    answer(
        orch,
        request,
        db,
        (project, &project_id),
        query,
        change,
        None,
    )
    .await
}

async fn project_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    project_id: &str,
    to: Option<&str>,
) -> Result<Change, String> {
    let nothing_named = |why: String| {
        format!(
            "{why} Name what to rank from: `cairn://p/{project}/impact?files=PATH,PATH` or \
             `cairn://p/{project}/impact?to=<branch>`."
        )
    };
    let (from, to) = match to {
        Some(to) => (
            resolve_named(orch, project_id, "from", "main").await?,
            resolve_named(orch, project_id, "to", to).await?,
        ),
        None => {
            let to = resolve_caller(orch, request, project_id, "to")
                .await
                .map_err(nothing_named)?;
            let from = resolve_from(orch, request, project_id, None).await?;
            if from.resolution.rev == to.resolution.rev {
                return Err(nothing_named(format!(
                    "The calling node has no branch of its own (it works on `{}`), so there is no \
                     change to rank.",
                    to.resolution.rev
                )));
            }
            (from, to)
        }
    };
    let base = fork(&to.resolution.repository_path, from.commit(), to.commit()).await?;
    Ok(Change {
        store: ObjectStore::new(&to.resolution.object_repository_path, None)?,
        base,
        tip: to.commit().to_string(),
        label: to.label,
    })
}

async fn fork(repository: &std::path::Path, from: &str, to: &str) -> Result<String, String> {
    cairn_vcs::history::ancestry(repository, from, to, 0, HISTORY_LIMIT)
        .await
        .map_err(|error| error.to_string())?
        .merge_base
        .ok_or_else(|| {
            format!(
                "{} and {} share no history, so there is no change to rank",
                short(from),
                short(to)
            )
        })
}

pub(super) async fn read_node_impact(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    node: NodeCoordinate<'_>,
    params: &[QueryParam],
) -> Result<String, String> {
    let query = parse_query(params, false)?;
    let NodeCoordinate {
        project,
        number,
        exec_seq,
        node_id,
    } = node;
    let (key, name) = (project.to_owned(), node_id.to_owned());
    let job = read_resource(db, move |conn| {
        Box::pin(async move { find_node_job(conn, &key, number, exec_seq, &name).await })
    })
    .await?;
    let range = cairn_core_base::diff::resolve_node_range(
        db,
        &job.id,
        &orch.jj_binary_path,
        &orch.config_dir,
    )
    .await?
    .ok_or_else(|| {
        format!(
            "This node has no branch, so there is no change to rank. Read \
             cairn://p/{project}/impact?files=PATH,PATH instead."
        )
    })?;
    let change = Change {
        label: range.branch.unwrap_or_else(|| node_id.to_string()),
        store: range.store,
        base: range.base_sha,
        tip: range.tip_sha,
    };
    let project_id = project_id_by_key(db, project).await?;
    answer(
        orch,
        request,
        db,
        (project, &project_id),
        query,
        Some(change),
        Some(&job.id),
    )
    .await
}

async fn answer(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    (project, project_id): (&str, &str),
    query: ImpactQuery,
    change: Option<Change>,
    node_job: Option<&str>,
) -> Result<String, String> {
    let adjustments = query.adjustments.clone();
    let json = query.json;
    let limit = query.limit;
    let (state, body) = match impact::current(orch, db, project_id).await? {
        ImpactView::Unavailable { reason } => {
            let body = format!("# Impact\n\nNo impact graph is available: {reason}.");
            (
                serde_json::json!({"state": "unavailable", "reason": reason}),
                body,
            )
        }
        ImpactView::Warming { head } => {
            let body = format!(
                "# Impact\n\nThis project's impact graph is being built at `{}`, so nothing has been \
                 ranked yet. Read this address again in a moment.",
                short(&head)
            );
            (
                serde_json::json!({"state": "warming", "commit": head}),
                body,
            )
        }
        ImpactView::Ready { graph, repo, newer } => {
            // WHY: the graph's commit, not the live branch, is what an overlay edits; an
            // archived tip the store no longer indexes still has its recorded base.
            let range = change
                .as_ref()
                .map(|change| (change.base.clone(), change.tip.clone()));
            let left = match range {
                Some((base, tip)) => {
                    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
                    Some(fork(&store, graph.commit(), &tip).await.unwrap_or(base))
                }
                None => None,
            };
            let visible = impact::readable(orch, &repo);
            let mut answer = {
                let graph = graph.clone();
                let visible = impact::readable(orch, &repo);
                tokio::task::spawn_blocking(move || {
                    rank(&graph, newer, query, change.zip(left), &visible)
                })
                .await
                .map_err(|error| format!("The impact task failed: {error}"))??
            };
            if answer.profile == ImpactProfile::Explore {
                enrich(
                    db,
                    (project, project_id),
                    &graph,
                    &visible,
                    limit,
                    node_job,
                    &mut answer,
                )
                .await?;
                let seeds = exploration_seeds(&answer);
                impact::remember_exploration(
                    orch,
                    request,
                    project_id,
                    &seeds,
                    answer.files.iter().map(|file| file.path.as_str()),
                )
                .await;
            }
            let mut value = serde_json::to_value(&answer)
                .map_err(|error| format!("Impact could not be serialized: {error}"))?;
            value["state"] = "ready".into();
            (value, render(&answer))
        }
    };
    if json {
        let mut state = state;
        if !adjustments.is_empty() {
            state["adjusted"] = adjustments
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .into();
        }
        return serde_json::to_string_pretty(&state)
            .map_err(|error| format!("Impact could not be serialized: {error}"));
    }
    if adjustments.is_empty() {
        return Ok(body);
    }
    Ok(format!("{}\n\n{body}", adjustment::render(&adjustments)))
}

fn rank(
    graph: &cairn_impact::ImpactGraph,
    newer: Option<String>,
    query: ImpactQuery,
    change: Option<(Change, String)>,
    visible: &dyn Fn(&str) -> bool,
) -> Result<Answer, String> {
    let limits = ObjectReadLimits::new(Some(128), None, None, HISTORY_LIMIT);
    let changes = change
        .as_ref()
        .map(|(change, _)| {
            change
                .store
                .name_status(&change.base, &change.tip, &limits)
                .map_err(|error| error.to_string())
        })
        .transpose()?;
    let deleted = changes
        .iter()
        .flatten()
        .filter(|change| change.new_oid.is_none())
        .map(|change| change.path.clone())
        .collect();
    let changed: Option<BTreeSet<&str>> = changes
        .as_ref()
        .map(|changes| changes.iter().map(|file| file.path.as_str()).collect());
    let mut unreadable = Vec::new();
    let mut excluded = Vec::new();
    let mut not_in_change = Vec::new();
    let seeds: Vec<String> = match query.files {
        Some(named) => named
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|path| {
                if !visible(&path) {
                    unreadable.push(path);
                } else if changed
                    .as_ref()
                    .is_some_and(|files| !files.contains(path.as_str()))
                {
                    not_in_change.push(path);
                } else if !cairn_impact::is_code(&path) {
                    excluded.push(path);
                } else {
                    return Some(path);
                }
                None
            })
            .collect(),
        None => changed
            .into_iter()
            .flatten()
            .filter(|path| cairn_impact::is_code(path) && visible(path))
            .map(str::to_owned)
            .collect(),
    };
    let automatic_symbols = if let Some(((change, _), changes)) = change.as_ref().zip(changes) {
        let named: BTreeSet<_> = seeds.iter().map(String::as_str).collect();
        changed_symbols(
            &change.store,
            changes
                .into_iter()
                .filter(|edit| named.contains(edit.path.as_str())),
            &limits,
        )
    } else {
        Vec::new()
    };
    let Impact {
        profile,
        files,
        missing,
        truncated,
    } = graph.query(&ImpactRequest {
        profile: query.profile,
        changed_symbols: &automatic_symbols,
        symbols: &query.symbols,
        seeds: &seeds,
        branch: change.as_ref().map(|(change, fork)| BranchChange {
            store: &change.store,
            fork,
            tip: &change.tip,
        }),
        limit: query.limit,
        visible,
    })?;
    let preflight = change.as_ref().map(|(change, _)| {
        match preflight(graph, &change.store, &change.base, &change.tip) {
            Preflight::Checked {
                mut findings,
                unjudged,
                truncated,
            } => {
                findings.retain(|found| {
                    [&found.file, &found.declaration.file]
                        .into_iter()
                        .all(|path| cairn_impact::is_code(path) && visible(path))
                });
                Preflight::Checked {
                    findings,
                    unjudged,
                    truncated,
                }
            }
            other => other,
        }
    });
    let context_symbols = query
        .symbols
        .into_iter()
        .chain(automatic_symbols.into_iter().map(|symbol| symbol.name))
        .collect();
    Ok(Answer {
        profile,
        deleted,
        context_symbols,
        symbols: Vec::new(),
        institutional: Vec::new(),
        tenet_partial: false,
        graph_commit: graph.commit().to_string(),
        newer_commit: newer,
        change: change.map(|(change, _)| ChangeRange {
            label: change.label,
            base: change.base,
            tip: change.tip,
        }),
        seeds: seeds
            .into_iter()
            .filter(|path| !missing.contains(path))
            .collect(),
        not_found: missing,
        not_in_change,
        unreadable,
        excluded,
        truncated,
        files,
        preflight,
    })
}

fn exploration_seeds(answer: &Answer) -> Vec<String> {
    if answer.seeds.is_empty() {
        answer
            .files
            .iter()
            .filter(|file| {
                file.reasons
                    .iter()
                    .any(|reason| reason.kind == ReasonKind::SymbolRef)
            })
            .take(4)
            .map(|file| file.path.clone())
            .collect()
    } else {
        answer
            .seeds
            .iter()
            .take(MAX_CONTEXT_FILES)
            .cloned()
            .collect()
    }
}

fn cut_to_limit(files: &mut Vec<ImpactedFile>, limit: usize, sibling_reads: &BTreeSet<String>) {
    let reserved = sibling_reads.len().min(limit / 4);
    let (mut kept, mut others) = (0, 0);
    files.retain(|file| {
        let sibling = sibling_reads.contains(&file.path);
        if kept == limit || (!sibling && others == limit - reserved) {
            return false;
        }
        kept += 1;
        others += usize::from(!sibling);
        true
    });
}

async fn enrich(
    db: &LocalDb,
    (project, project_id): (&str, &str),
    graph: &cairn_impact::ImpactGraph,
    visible: &(dyn Fn(&str) -> bool + Sync),
    limit: usize,
    node_job: Option<&str>,
    answer: &mut Answer,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    let seeds = exploration_seeds(answer);
    let edges = cairn_db::living_impact::ranked_adjacent(db, project_id, &seeds, now)
        .await
        .map_err(|error| error.to_string())?;
    let baseline = answer
        .files
        .first()
        .map_or(1.0, |file| file.score.max(0.01));
    let mut support = BTreeMap::<String, (String, f64)>::new();
    for edge in edges {
        let (from, target) = match (seeds.contains(&edge.left), seeds.contains(&edge.right)) {
            (true, false) => (edge.left, edge.right),
            (false, true) => (edge.right, edge.left),
            _ => continue,
        };
        if !visible(&target) || !graph.contains_code(&target) || answer.deleted.contains(&target) {
            continue;
        }
        if support
            .get(&target)
            .is_none_or(|(_, weight)| *weight < edge.weight)
        {
            support.insert(target, (from, edge.weight));
        }
    }
    let mut gaps: Vec<_> = support
        .into_iter()
        .map(|(path, (from, weight))| (path, Some(from), None, weight))
        .collect();
    let mut sibling_reads = BTreeSet::new();
    if let Some(job) = node_job {
        let keep = |path: &str| {
            visible(path)
                && graph.contains_code(path)
                && !answer.deleted.contains(path)
                && !answer.seeds.iter().any(|seed| seed == path)
        };
        let mut readers = BTreeMap::<String, Option<String>>::new();
        for read in cairn_db::living_impact::sibling_reads(db, job, now, &keep)
            .await
            .map_err(|error| error.to_string())?
        {
            if !readers.contains_key(&read.job_id) {
                let uri = cairn_db::lineage::home_uri_for_job(db, &read.job_id)
                    .await
                    .map_err(|error| error.to_string())?;
                readers.insert(read.job_id.clone(), uri);
            }
            sibling_reads.insert(read.path.clone());
            gaps.push((read.path, None, readers[&read.job_id].clone(), read.weight));
        }
    }
    for (path, from, via, weight) in gaps {
        let gain = 0.15 * baseline * weight / (1.0 + weight);
        let reason = Reason {
            kind: ReasonKind::GapFill,
            from,
            via,
        };
        if let Some(file) = answer.files.iter_mut().find(|file| file.path == path) {
            file.score += gain;
            file.reasons.truncate(2);
            file.reasons.push(reason);
        } else {
            answer.files.push(ImpactedFile {
                path,
                score: gain,
                reasons: vec![reason],
            });
        }
    }
    answer.files.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.path.cmp(&b.path))
    });
    cut_to_limit(&mut answer.files, limit, &sibling_reads);

    let mut symbols = BTreeMap::<String, f64>::new();
    for file in &answer.files {
        for reason in &file.reasons {
            if let (ReasonKind::SymbolRef, Some(name)) = (reason.kind, &reason.via) {
                let score = symbols.entry(name.clone()).or_default();
                *score = score.max(file.score);
            }
        }
    }
    answer.symbols = symbols
        .into_iter()
        .map(|(name, score)| RankedSymbol {
            uri: CairnResource::ProjectSymbols {
                project: project.to_owned(),
                symbol: Some(name.clone()),
            }
            .to_uri(),
            name,
            score,
        })
        .collect();
    answer.symbols.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.name.cmp(&b.name))
    });
    answer.symbols.truncate(MAX_SEED_SYMBOLS);

    let mut seen = BTreeSet::new();
    let paths: Vec<_> = seeds
        .iter()
        .chain(answer.files.iter().map(|f| &f.path))
        .filter(|path| seen.insert(path.as_str()))
        .take(MAX_CONTEXT_FILES)
        .cloned()
        .collect();
    if paths.is_empty() {
        return Ok(());
    }
    let context = graph.context_terms(&paths, &answer.context_symbols);
    let mut hits = BTreeMap::<String, InstitutionalHit>::new();
    let mut insert = |hit: InstitutionalHit| {
        if hits.get(&hit.uri).is_none_or(|old| hit.score > old.score) {
            hits.insert(hit.uri.clone(), hit);
        }
    };
    for (i, path) in paths.iter().enumerate() {
        for row in cairn_db::file_history::recent_for_project(
            db,
            project_id,
            path,
            now - ISSUE_LOOKBACK,
            6,
        )
        .await
        .map_err(|error| error.to_string())?
        {
            let age = now.saturating_sub(row.created_at).max(0) as f64;
            let score = 3.0 / (1.0 + i as f64 / 8.0 + age / (90.0 * 86_400.0));
            insert(InstitutionalHit {
                uri: build_issue_uri(&row.project_key, row.issue_number),
                score,
                reason: Reason {
                    kind: ReasonKind::Issue,
                    from: Some(path.clone()),
                    via: None,
                },
                pull_request: row.pr_number.map(|number| PullRequest {
                    number,
                    url: row.pr_url,
                }),
                plan: row.plan_node.map(|(seq, node)| {
                    build_node_artifact_uri_named(
                        &row.project_key,
                        row.issue_number,
                        seq,
                        &node,
                        Some("plan"),
                    )
                }),
            });
        }
    }
    const MAX_GENERAL_TENET_POSTINGS: usize = 12;
    let tenet_context = context.clone();
    let (postings, partial) = cairn_core::tenets::fold_approved_passages(
        db,
        project_id,
        BTreeMap::new(),
        move |postings, number, statement, rationale| {
            for hit in tenet_context.matches(&format!("{statement}\n{rationale}")) {
                let (_, numbers) = postings
                    .entry(hit.via.clone())
                    .or_insert_with(|| (hit.clone(), BTreeSet::new()));
                if hit.via == hit.from {
                    numbers.insert(number.to_string());
                    if numbers.len() > MAX_INSTITUTIONAL {
                        numbers.pop_last();
                    }
                } else if numbers.len() <= MAX_GENERAL_TENET_POSTINGS {
                    numbers.insert(number.to_string());
                }
            }
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    answer.tenet_partial = partial;
    for (hit, numbers) in postings.into_values() {
        if hit.via != hit.from && numbers.len() > MAX_GENERAL_TENET_POSTINGS {
            continue;
        }
        for number in numbers {
            insert(InstitutionalHit {
                uri: build_project_tenet_uri(project, &number),
                score: hit.weight,
                reason: Reason {
                    kind: ReasonKind::Tenet,
                    from: Some(hit.from.clone()),
                    via: Some(hit.via.clone()),
                },
                pull_request: None,
                plan: None,
            });
        }
    }
    for (path, hit) in graph.linked_documents(&context, visible) {
        let uri = match path
            .strip_prefix(cairn_impact::skill_path_prefix())
            .and_then(|path| path.split_once('/'))
        {
            Some((id, "SKILL.md")) => build_project_skill_uri(project, id, &[]),
            _ => format!("file:{path}"),
        };
        insert(InstitutionalHit {
            uri,
            score: hit.weight,
            reason: Reason {
                kind: ReasonKind::Doc,
                from: Some(hit.from),
                via: Some(hit.via),
            },
            pull_request: None,
            plan: None,
        });
    }
    answer.institutional = hits.into_values().collect();
    answer
        .institutional
        .sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.uri.cmp(&b.uri)));
    answer.institutional.truncate(limit.min(MAX_INSTITUTIONAL));
    Ok(())
}

fn named(paths: &[String]) -> String {
    let shown = paths
        .iter()
        .take(SEEDS_SHOWN)
        .map(|path| format!("`{path}`"))
        .collect::<Vec<_>>()
        .join(", ");
    match paths.len().saturating_sub(SEEDS_SHOWN) {
        0 => shown,
        more => format!("{shown} and {more} more"),
    }
}

fn describe(finding: &Finding) -> String {
    let what = match finding.check_id.as_str() {
        "broken_relative_module" => "imports a module that no longer resolves",
        "deleted_export" => "imports a name that is no longer exported",
        "fixed_arity_mismatch" => "calls with the old number of arguments",
        other => other,
    };
    format!(
        "- `{}:{}` {what}: `{}` (declared at `{}:{}`)\n",
        finding.file,
        finding.line,
        finding.symbol,
        finding.declaration.file,
        finding.declaration.line
    )
}

fn render(answer: &Answer) -> String {
    let mut out = String::from("# Impact\n\n");
    if let Some(change) = &answer.change {
        out.push_str(&format!(
            "- Change: `{}` ({}..{})\n",
            change.label,
            short(&change.base),
            short(&change.tip)
        ));
    }
    if !answer.seeds.is_empty() {
        out.push_str(&format!(
            "- Ranked from {} file{}: {}\n",
            answer.seeds.len(),
            if answer.seeds.len() == 1 { "" } else { "s" },
            named(&answer.seeds)
        ));
    }
    out.push_str(&format!("- Graph: `{}`", short(&answer.graph_commit)));
    if let Some(newer) = &answer.newer_commit {
        out.push_str(&format!(", updating to `{}`", short(newer)));
    }
    out.push('\n');
    for (paths, what) in [
        (&answer.not_found, "Not found, so not ranked"),
        (
            &answer.not_in_change,
            "Not changed by this revision, so not ranked",
        ),
        (&answer.unreadable, "Not readable here, so not ranked"),
        (&answer.excluded, "Not a code seed, so not ranked"),
    ] {
        if !paths.is_empty() {
            out.push_str(&format!("- {what}: {}\n", named(paths)));
        }
    }
    if answer.truncated {
        out.push_str(
            "- This change is too large to apply in full: only part of it is reflected in the \
             imports below.\n",
        );
    }
    out.push_str("\n## Likely affected\n\n");
    if answer.files.is_empty() {
        out.push_str("Nothing was ranked: no other file matched the seeds.\n");
    }
    for (index, file) in answer.files.iter().enumerate() {
        let reasons = file
            .reasons
            .iter()
            .map(|reason| {
                if let (ReasonKind::SymbolRef, Some(symbol)) = (reason.kind, &reason.via) {
                    return match &reason.from {
                        Some(path) => format!("{}: `{symbol}` from `{path}`", reason.kind.label()),
                        None => format!("{}: `{symbol}`", reason.kind.label()),
                    };
                }
                if let (ReasonKind::GapFill, None) = (reason.kind, &reason.from) {
                    return match &reason.via {
                        Some(reader) => format!("read by `{reader}`"),
                        None => "read by another job on this issue".to_string(),
                    };
                }
                let via = reason
                    .via
                    .as_ref()
                    .map(|via| format!(" via `{via}`"))
                    .unwrap_or_default();
                format!(
                    "{} with `{}`{via}",
                    reason.kind.label(),
                    reason.from.as_deref().unwrap_or_default()
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        out.push_str(&format!(
            "{}. `{}` {:.4}: {reasons}\n",
            index + 1,
            file.path,
            file.score
        ));
    }
    if !answer.symbols.is_empty() {
        out.push_str("\n## Symbols\n\n");
        for symbol in &answer.symbols {
            out.push_str(&format!("- `{}` {:.4}\n", symbol.uri, symbol.score));
        }
    }
    if answer.profile == ImpactProfile::Explore {
        out.push_str("\n## Institutional context\n\n");
        if answer.tenet_partial {
            out.push_str("The approved tenet scan reached its work limit. Some matching tenets may be missing.\n\n");
        }
        if answer.institutional.is_empty() {
            out.push_str("No linked issues, tenets, or documents matched this neighborhood.\n");
        }
        for hit in &answer.institutional {
            let from = hit.reason.from.as_deref().unwrap_or_default();
            let via = hit
                .reason
                .via
                .as_ref()
                .map(|via| format!(" via `{via}`"))
                .unwrap_or_default();
            let pr = hit
                .pull_request
                .as_ref()
                .map(|pr| match &pr.url {
                    Some(url) => format!(" (PR [#{}]({url}))", pr.number),
                    None => format!(" (PR #{})", pr.number),
                })
                .unwrap_or_default();
            let plan = hit
                .plan
                .as_ref()
                .map(|uri| format!(" (plan: `{uri}`)"))
                .unwrap_or_default();
            out.push_str(&format!(
                "- `{}` {:.4}: {} for `{from}`{via}{pr}{plan}\n",
                hit.uri,
                hit.score,
                hit.reason.kind.label()
            ));
        }
    }
    match &answer.preflight {
        None | Some(Preflight::NotApplicable) => {}
        Some(Preflight::NotRun { reason }) => {
            out.push_str(&format!("\n## Proven breaks\n\nNot checked: {reason}.\n"))
        }
        Some(Preflight::Checked {
            findings,
            unjudged,
            truncated,
        }) => {
            out.push_str("\n## Proven breaks\n\n");
            if findings.is_empty() {
                out.push_str("None proven. This is not a compile check.\n");
            }
            findings
                .iter()
                .for_each(|found| out.push_str(&describe(found)));
            if *unjudged > 0 {
                out.push_str(&format!(
                    "\n{unjudged} file{} used syntax the rules do not judge.\n",
                    if *unjudged == 1 { "" } else { "s" }
                ));
            }
            if *truncated {
                out.push_str("\nMore files import this change than were examined.\n");
            }
        }
    }
    out
}

#[cfg(test)]
mod tests;
