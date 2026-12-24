use std::collections::BTreeSet;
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
    changed_symbols, preflight, BranchChange, Finding, Impact, ImpactRequest, ImpactedFile,
    Preflight, ReasonKind, MAX_SEED_SYMBOLS,
};
use serde::Serialize;

use super::common::{find_node_job, read_resource, NodeCoordinate};
use super::vcs::{resolve_caller, resolve_from, resolve_named};

const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 100;
const SEEDS_SHOWN: usize = 10;
const HISTORY_LIMIT: Duration = Duration::from_secs(30);

#[derive(Debug, PartialEq, Eq)]
struct ImpactQuery {
    files: Option<Vec<String>>,
    symbols: Vec<String>,
    to: Option<String>,
    limit: usize,
    json: bool,
    adjustments: Vec<Adjustment>,
}

fn parse_query(params: &[QueryParam], accepts_to: bool) -> Result<ImpactQuery, String> {
    let mut query = ImpactQuery {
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
                    "files, symbols, to, limit, format"
                } else {
                    "files, symbols, limit, format"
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
    graph_commit: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    newer_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    change: Option<ChangeRange>,
    seeds: Vec<String>,
    not_found: Vec<String>,
    not_in_change: Vec<String>,
    unreadable: Vec<String>,
    truncated: bool,
    files: Vec<ImpactedFile>,
    preflight: Option<Preflight>,
}

#[derive(Debug, Serialize)]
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
    answer(orch, db, &project_id, query, change).await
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
    answer(orch, db, &project_id, query, Some(change)).await
}

async fn answer(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    query: ImpactQuery,
    change: Option<Change>,
) -> Result<String, String> {
    let adjustments = query.adjustments.clone();
    let json = query.json;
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
            let answer = tokio::task::spawn_blocking(move || {
                rank(&graph, newer, query, change.zip(left), &visible)
            })
            .await
            .map_err(|error| format!("The impact task failed: {error}"))??;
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
    let changed: Option<BTreeSet<&str>> = changes
        .as_ref()
        .map(|changes| changes.iter().map(|file| file.path.as_str()).collect());
    let mut unreadable = Vec::new();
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
                } else {
                    return Some(path);
                }
                None
            })
            .collect(),
        None => changed
            .into_iter()
            .flatten()
            .filter(|path| visible(path))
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
        files,
        missing,
        truncated,
    } = graph.query(&ImpactRequest {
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
                findings.retain(|found| visible(&found.file) && visible(&found.declaration.file));
                Preflight::Checked {
                    findings,
                    unjudged,
                    truncated,
                }
            }
            other => other,
        }
    });
    Ok(Answer {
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
        truncated,
        files,
        preflight,
    })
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
