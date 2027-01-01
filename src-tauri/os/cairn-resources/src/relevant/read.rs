use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use cairn_codec::objects::ObjectReadLimits;
use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::projects::impact::{self, ImpactView};
use cairn_core_base::run_context::project_id_by_key;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::tool_calls;
use cairn_impact::{changed_symbols, ChangedSymbol, Reason, ReasonKind};
use cairn_uri::{build_issue_uri, CairnResource};
use serde_json::{json, Value};

use super::situation::{self, Sources};
use super::{rank, shown, Item, Kind, Ranking, Scope, Situation};
use crate::active_overlap;
use crate::common::NodeCoordinate;

const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 100;
const RECENT_CALLS: usize = 12;
const DIFF_LIMIT: Duration = Duration::from_secs(10);

#[derive(Debug, Default, PartialEq)]
struct Asked {
    focus: String,
    kinds: Option<BTreeSet<Kind>>,
    files: Vec<String>,
    symbols: Vec<String>,
    limit: Option<usize>,
    json: bool,
}

fn listed(value: &str) -> impl Iterator<Item = &str> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
}

fn parse(params: &[QueryParam]) -> Result<Asked, String> {
    let mut asked = Asked::default();
    for param in params {
        let value = param.value.trim();
        match param.key.as_str() {
            "focus" => asked.focus = value.to_owned(),
            "kinds" => {
                let mut kinds = BTreeSet::new();
                for kind in listed(value) {
                    kinds.insert(match kind {
                        "files" => Kind::Files,
                        "symbols" => Kind::Symbols,
                        "issues" => Kind::Issues,
                        "tenets" => Kind::Tenets,
                        "docs" => Kind::Docs,
                        "skills" => Kind::Skills,
                        other => {
                            return Err(format!(
                                "Unknown kind '{other}'. Expected files, symbols, issues, tenets, docs or skills."
                            ))
                        }
                    });
                }
                asked.kinds = (!kinds.is_empty()).then_some(kinds);
            }
            "files" => asked.files = cairn_impact::address::named_files(value),
            "symbols" => asked.symbols = cairn_impact::address::named_symbols(value)?,
            "limit" => {
                asked.limit = Some(
                    value
                        .parse()
                        .ok()
                        .filter(|limit| (1..=MAX_LIMIT).contains(limit))
                        .ok_or_else(|| format!("limit must be between 1 and {MAX_LIMIT}"))?,
                );
            }
            "format" if value == "json" => asked.json = true,
            "format" => return Err(format!("Invalid format '{value}'. Expected json.")),
            other => {
                return Err(format!(
                    "Unsupported query parameter '{other}' for relevant; accepted: focus, kinds, files, symbols, limit, format"
                ))
            }
        }
    }
    Ok(asked)
}

struct Gathered {
    situation: Situation,
    sources: Vec<String>,
    opened: usize,
    overlap: Option<(i32, String)>,
}

#[derive(Default)]
struct Changed {
    files: Vec<String>,
    deleted: Vec<String>,
    symbols: Vec<ChangedSymbol>,
}

async fn changed(orch: &Orchestrator, db: &LocalDb, job: &str) -> Changed {
    let Ok(Some(range)) =
        cairn_core_base::diff::resolve_node_range(db, job, &orch.jj_binary_path, &orch.config_dir)
            .await
    else {
        return Changed::default();
    };
    if range.base_sha == range.tip_sha {
        return Changed::default();
    }
    tokio::task::spawn_blocking(move || {
        let limits = ObjectReadLimits::new(Some(128), None, None, DIFF_LIMIT);
        let edits = range
            .store
            .name_status(&range.base_sha, &range.tip_sha, &limits)
            .unwrap_or_default();
        let (deleted, kept): (Vec<_>, Vec<_>) =
            edits.iter().partition(|edit| edit.new_oid.is_none());
        let paths = |edits: Vec<&cairn_codec::objects::NameStatus>| {
            edits.into_iter().map(|edit| edit.path.clone()).collect()
        };
        let (files, deleted) = (paths(kept), paths(deleted));
        Changed {
            files,
            deleted,
            symbols: changed_symbols(&range.store, edits, &limits),
        }
    })
    .await
    .unwrap_or_default()
}

async fn gather(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    job: &str,
    asked: &Asked,
) -> Result<Gathered, String> {
    let failed = |error: cairn_core_base::storage::DbError| error.to_string();
    let standing = cairn_db::situation::standing(db, job)
        .await
        .map_err(failed)?
        .ok_or("This home has no session to rank for.")?;
    let is_task = standing.parent_job_id.is_some();
    let is_thread = standing.thread_id.is_some() && !is_task;
    let mut texts = Sources {
        focus: asked.focus.clone(),
        ..Sources::default()
    };
    if is_task {
        texts.assignment = cairn_db::situation::launch_text(db, job)
            .await
            .map_err(failed)?
            .unwrap_or_default();
    } else if let Some((title, description)) = &standing.issue {
        texts.assignment = format!("{title}\n\n{description}");
    }
    if let Some(session) = &standing.session_id {
        if let Some((kind, content)) = cairn_db::situation::latest_trigger(db, session)
            .await
            .map_err(failed)?
        {
            texts.message = situation::trigger(&kind, &content);
        }
    }
    texts.todos = cairn_db::situation::open_todos(db, job)
        .await
        .map_err(failed)?
        .join("\n");
    texts.plan = cairn_db::situation::latest_plan(db, job)
        .await
        .map_err(failed)?
        .unwrap_or_default();
    if let Some(thread) = standing.thread_id.as_ref().filter(|_| is_thread) {
        texts.working = cairn_db::situation::working_note(db, thread)
            .await
            .map_err(failed)?
            .unwrap_or_default();
    }
    let calls = tool_calls::touching(db, job, standing.session_started * 1000)
        .await
        .map_err(failed)?;
    let mut seen: BTreeSet<String> =
        cairn_db::situation::files_touched(db, job, standing.session_started)
            .await
            .map_err(failed)?
            .iter()
            .filter_map(|path| situation::canonical(&format!("file:{path}"), project))
            .collect();
    let mut anchors = asked.files.clone();
    for (index, call) in calls.iter().enumerate() {
        for target in situation::targets(call) {
            let Some(uri) = situation::canonical(&target, project) else {
                continue;
            };
            if let Some(path) = uri.strip_prefix("file:").filter(|_| index < RECENT_CALLS) {
                if !anchors.iter().any(|anchor| anchor == path) {
                    anchors.push(path.to_owned());
                }
            }
            seen.insert(uri);
        }
    }
    let opened = seen.len();
    let recent = anchors.len() - asked.files.len();
    let owner = owner(db, job, &standing).await?;
    let changed = match is_thread || standing.issue_id.is_none() {
        true => Changed::default(),
        false => changed(orch, db, &owner).await,
    };
    for path in &changed.files {
        if !anchors.contains(path) {
            anchors.push(path.clone());
        }
    }
    seen.extend(
        changed
            .files
            .iter()
            .chain(&changed.deleted)
            .chain(&asked.files)
            .map(|path| format!("file:{path}")),
    );
    let own_issue = standing
        .issue_number
        .and_then(|number| i32::try_from(number).ok());
    seen.extend(own_issue.map(|number| build_issue_uri(project, number)));
    let mut sources: Vec<String> = [
        (!texts.focus.is_empty(), "your focus"),
        (!texts.assignment.is_empty() && is_task, "your task prompt"),
        (!texts.assignment.is_empty() && !is_task, "the issue"),
        (!texts.message.is_empty(), "the latest message"),
        (!texts.todos.is_empty(), "open todos"),
        (!texts.plan.is_empty(), "the plan"),
        (!texts.working.is_empty(), "your working note"),
    ]
    .into_iter()
    .filter(|(present, _)| *present)
    .map(|(_, name)| name.to_owned())
    .collect();
    for (count, what) in [
        (asked.files.len(), "named"),
        (recent, "recently opened"),
        (changed.files.len(), "changed"),
    ] {
        if count > 0 {
            let plural = if count == 1 { "" } else { "s" };
            sources.push(format!("{count} {what} file{plural}"));
        }
    }
    Ok(Gathered {
        situation: Situation {
            texts: texts.texts(),
            anchors,
            symbols: asked.symbols.clone(),
            changed_symbols: changed.symbols,
            siblings_of: standing.issue_id.as_ref().map(|_| job.to_owned()),
            seen,
            kinds: asked.kinds.clone(),
            ..Situation::default()
        },
        sources,
        opened,
        overlap: own_issue.map(|number| (number, owner)),
    })
}

async fn owner(
    db: &LocalDb,
    job: &str,
    standing: &cairn_db::situation::Standing,
) -> Result<String, String> {
    let mut owner = job.to_owned();
    let mut next = standing.parent_job_id.clone();
    while let Some(parent) = next {
        next = cairn_db::situation::standing(db, &parent)
            .await
            .map_err(|error| error.to_string())?
            .and_then(|standing| standing.parent_job_id);
        owner = parent;
    }
    Ok(owner)
}

pub(crate) async fn read_relevant(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    home: NodeCoordinate<'_>,
    task_name: Option<&str>,
    params: &[QueryParam],
) -> Result<String, String> {
    let asked = parse(params)?;
    let NodeCoordinate {
        project,
        number,
        exec_seq,
        node_id,
    } = home;
    let job = cairn_core_base::jobs::queries::job_id_for_node_coordinate(
        db, project, number, exec_seq, node_id, task_name,
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("No session was found at this address in {project}."))?;
    let project_id = project_id_by_key(db, project).await?;
    let (graph, repo) = match impact::current(orch, db, &project_id).await? {
        ImpactView::Ready { graph, repo, .. } => (graph, repo),
        ImpactView::Warming { head } => {
            return Ok(unready(
                asked.json,
                json!({"state": "warming", "commit": head}),
                "This project's graph is being built, so nothing has been ranked yet. Read this address again in a moment.",
            ))
        }
        ImpactView::Unavailable { reason } => {
            return Ok(unready(
                asked.json,
                json!({"state": "unavailable", "reason": reason}),
                &format!("Nothing can be ranked: {reason}."),
            ))
        }
    };
    let Gathered {
        situation,
        sources,
        opened,
        overlap,
    } = gather(orch, db, project, &job, &asked).await?;
    let scope = Scope {
        db,
        project,
        project_id: &project_id,
        graph: &graph,
        institutions: &orch.institutions,
        visible: Arc::new(impact::readable(orch, &repo)),
        now: chrono::Utc::now().timestamp(),
    };
    let limit = asked.limit.unwrap_or(DEFAULT_LIMIT);
    let overlaps = async {
        match &overlap {
            Some((number, owner)) => {
                active_overlap::lookup(orch, db, project, *number, owner, None).await
            }
            None => Vec::new(),
        }
    };
    let (ranking, overlaps) = tokio::join!(rank(&scope, Arc::new(situation), limit), overlaps);
    let Ranking {
        files,
        others,
        symbols,
        paired,
        tenets_partial: partial,
        stages_ms,
    } = ranking?;
    tracing::debug!(stages = ?stages_ms, "ranked what is relevant");
    let items = shown(files, others, limit);
    impact::remember_exploration(
        orch,
        request,
        &project_id,
        &paired,
        items
            .iter()
            .filter(|item| item.kind == Kind::Files)
            .filter_map(|file| file.uri.strip_prefix("file:")),
    )
    .await;
    let symbols: Vec<String> = symbols
        .into_iter()
        .map(|name| {
            CairnResource::ProjectSymbols {
                project: project.to_owned(),
                symbol: Some(name),
            }
            .to_uri()
        })
        .collect();
    if asked.json {
        let mut value = json!({
            "state": "ready", "graphCommit": graph.commit(), "rankedFrom": sources,
            "alreadyOpened": opened, "items": items, "symbols": symbols, "tenetsPartial": partial,
        });
        if !overlaps.is_empty() {
            value["activeOverlap"] = serde_json::to_value(&overlaps)
                .map_err(|error| format!("Active overlap could not be serialized: {error}"))?;
        }
        return serde_json::to_string_pretty(&value)
            .map_err(|error| format!("The answer could not be serialized: {error}"));
    }
    let mut body = render(&sources, opened, &items, &symbols, partial);
    if !overlaps.is_empty() {
        body.push('\n');
        body.push_str(&active_overlap::render(&overlaps));
    }
    Ok(body)
}

fn unready(json: bool, state: Value, text: &str) -> String {
    if json {
        format!("{state:#}")
    } else {
        format!("# Relevant now\n\n{text}")
    }
}

fn describe(reason: &Reason) -> String {
    let label = reason.kind.label();
    let (from, via) = (reason.from.as_deref(), reason.via.as_deref());
    match reason.kind {
        ReasonKind::Named => label.to_owned(),
        ReasonKind::Words => format!("{label}: {}", via.unwrap_or_default()),
        ReasonKind::SiblingRead => match via {
            Some(reader) => format!("{label} `{reader}`"),
            None => format!("{label} another job on this issue"),
        },
        ReasonKind::SymbolRef => match from {
            Some(path) => format!("{label}: `{}` from `{path}`", via.unwrap_or_default()),
            None => format!("{label}: `{}`", via.unwrap_or_default()),
        },
        ReasonKind::Tenet | ReasonKind::Doc => {
            format!("mentions `{}`", via.or(from).unwrap_or_default())
        }
        ReasonKind::Issue => format!("changed `{}`", from.unwrap_or_default()),
        ReasonKind::CoChange | ReasonKind::Import | ReasonKind::GapFill => {
            let via = via.map(|via| format!(" via `{via}`")).unwrap_or_default();
            format!("{label} with `{}`{via}", from.unwrap_or_default())
        }
    }
}

fn render(
    sources: &[String],
    opened: usize,
    items: &[Item],
    symbols: &[String],
    partial: bool,
) -> String {
    const TITLE_CHARS: usize = 160;
    let mut out = String::from("# Relevant now\n\n");
    if sources.is_empty() {
        out.push_str("- Nothing to rank from yet. Add `?focus=` with a few words.\n");
    } else {
        out.push_str(&format!("- Ranked from: {}\n", sources.join(", ")));
    }
    if opened > 0 {
        out.push_str(&format!(
            "- Left out: {opened} address{} you already opened this session\n",
            if opened == 1 { "" } else { "es" }
        ));
    }
    if partial {
        out.push_str("- Some tenets were not checked: there are too many to scan.\n");
    }
    for (kind, heading) in [
        (Kind::Files, "Files"),
        (Kind::Issues, "Issues"),
        (Kind::Tenets, "Tenets"),
        (Kind::Docs, "Docs"),
        (Kind::Skills, "Skills"),
    ] {
        let mut group = items.iter().filter(|item| item.kind == kind).peekable();
        if group.peek().is_none() {
            continue;
        }
        out.push_str(&format!("\n## {heading}\n\n"));
        for item in group {
            let title = item.title.as_ref().map(|title| {
                let line = title.split_whitespace().collect::<Vec<_>>().join(" ");
                let short: String = line.chars().take(TITLE_CHARS).collect();
                let cut = if short.len() < line.len() { "…" } else { "" };
                format!(" {short}{cut}")
            });
            let reasons: Vec<_> = item.reasons.iter().map(describe).collect();
            let plan = item
                .plan
                .as_ref()
                .map(|plan| format!(" (plan `{plan}`)"))
                .unwrap_or_default();
            out.push_str(&format!(
                "- `{}`{} ({}){plan}\n",
                item.uri,
                title.unwrap_or_default(),
                reasons.join("; ")
            ));
        }
    }
    if !symbols.is_empty() {
        out.push_str("\n## Symbols\n\n");
        for uri in symbols {
            out.push_str(&format!("- `{uri}`\n"));
        }
    }
    if items.is_empty() && symbols.is_empty() {
        out.push_str("\nNothing else matched.\n");
    }
    out
}

#[cfg(test)]
mod tests;
