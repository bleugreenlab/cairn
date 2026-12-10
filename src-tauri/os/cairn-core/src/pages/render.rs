//! The page resources as agents read them.

use cairn_common::query::QueryParam;
use serde_json::Value;

use super::badge::{evaluate as evaluate_badge, BadgeSubject, PageBadgeState};
use super::headless::{PageReadAnswerer, RenderLimits, RenderOutcome, RenderRequest, RenderedPage};
use super::index::{list_project_pages, PageIndexFilter};
use super::log::{list as list_calls, PageCallOutcome, PageCallVerb};
use super::read::{is_page_read, PageReader};
use super::store::{list_owner_pages, load_page, PageAddress, PageOwner, PageRow};
use crate::mcp::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use crate::resource_support::paging::ReadLimits;
use crate::storage::LocalDb;

const INDEX_DEFAULT_LIMIT: usize = 50;
const INDEX_MAX_LIMIT: usize = 200;
const LOG_DEFAULT_LIMIT: usize = 50;
const LOG_MAX_LIMIT: usize = 500;

fn value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
        .filter(|value| !value.is_empty())
}

/// What a read of one page asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageView {
    /// The page rendered as text: what the operator sees.
    Rendered,
    /// Exactly what is stored.
    Source,
}

fn page_view(params: &[QueryParam]) -> Result<PageView, String> {
    if params.iter().any(|param| param.key == "screenshot") {
        return Err(
            "?screenshot is a later slice; read the page as text (the default), or open it in cairn:~/browser"
                .to_string(),
        );
    }
    match value(params, "format") {
        None | Some("text") => Ok(PageView::Rendered),
        Some("json") => Ok(PageView::Source),
        Some(other) => Err(format!(
            "page format must be text (the rendered page, the default) or json (its stored source), not {other}"
        )),
    }
}

fn wants_json(params: &[QueryParam], what: &str) -> Result<bool, String> {
    match value(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!("{what} format must be json, not {other}")),
    }
}

/// The listing's row limit under `limits`; `None` is every row.
fn limit(
    params: &[QueryParam],
    limits: ReadLimits,
    default: usize,
    max: usize,
) -> Result<Option<usize>, String> {
    let requested = match value(params, "limit") {
        None => None,
        Some(raw) => match raw.parse::<usize>() {
            Ok(n) if n >= 1 => Some(n),
            _ => return Err(format!("limit must be a positive integer, not {raw}")),
        },
    };
    Ok(limits.limit(requested, default, Some(max)))
}

fn str_field<'a>(data: &'a Value, key: &str) -> Option<&'a str> {
    data.get(key).and_then(Value::as_str)
}

/// The actor a badge failure found by `reader`'s read is recorded against.
fn reader_actor(reader: &PageReader) -> Value {
    reader
        .actor()
        .unwrap_or_else(|| serde_json::json!({ "kind": "anonymous" }))
}

/// A badge failure cut to one listing line.
fn badge_failure_excerpt(error: &str) -> String {
    const MAX_CHARS: usize = 200;
    let line = error.lines().next().unwrap_or_default();
    if line.chars().count() <= MAX_CHARS {
        line.to_string()
    } else {
        format!("{}…", line.chars().take(MAX_CHARS).collect::<String>())
    }
}

/// What a listing line says of a badge beyond the `[N]` beside the title: a
/// failed count is named, so a hidden badge is never read as zero.
fn badge_note(badge: Option<&PageBadgeState>) -> String {
    match badge.and_then(|badge| badge.error.as_deref()) {
        Some(error) => format!(" · badge hidden: {}", badge_failure_excerpt(error)),
        None => String::new(),
    }
}

/// ` [N]` for a shown badge, else nothing.
fn badge_suffix(badge: Option<&PageBadgeState>) -> String {
    badge
        .and_then(PageBadgeState::shown)
        .map_or_else(String::new, |count| format!(" [{count}]"))
}

/// `.../pages/{name}`: the page rendered as text (what the operator sees), or
/// `?format=json` for exactly what is stored; `?version=N` for an earlier
/// version.
pub async fn read_page(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    address: &PageAddress,
    params: &[QueryParam],
) -> Result<String, String> {
    let view = match page_view(params) {
        Ok(view) => view,
        Err(error) => return Err(error),
    };
    if view == PageView::Rendered && is_page_read(request) {
        return Err(
            "a page cannot read a page's rendered view; read it with ?format=json for its source"
                .to_string(),
        );
    }
    let version = match value(params, "version") {
        None => None,
        Some(raw) => match raw.parse::<i32>() {
            Ok(n) if n >= 1 => Some(n),
            _ => return Err(format!("version must be a positive integer, not {raw}")),
        },
    };
    let uri = address.uri();
    let (owner, row) = match load_page(db, address, version).await {
        Ok(Some(found)) => found,
        Ok(None) => {
            return Err(match version {
                Some(version) => format!("{uri} has no version {version}"),
                None => format!(
                    "No page at {uri}. Write one with mode `create`; read {} for the pages here.",
                    cairn_uri::build_node_pages_uri(
                        &address.project,
                        address.number,
                        address.exec_seq,
                        &address.node_id
                    )
                ),
            });
        }
        Err(error) => return Err(error),
    };
    if view == PageView::Source {
        return serde_json::to_string_pretty(&row.data)
            .map_err(|error| format!("Failed to render page: {error}"));
    }
    let latest = if version.is_some() {
        load_page(db, address, None)
            .await
            .ok()
            .flatten()
            .map_or(row.version, |(_, latest)| latest.version)
    } else {
        row.version
    };

    let project_id =
        match crate::mcp::handlers::run_context::project_id_by_key(db, &address.project).await {
            Ok(id) => id,
            Err(error) => return Err(error),
        };
    let reader = PageReader::for_request(orch, request).await;
    // Host-owned, so it is counted whether or not the page itself renders.
    let badge = evaluate_badge(
        orch,
        &BadgeSubject::of_page(&project_id, address, &owner, &row),
        &reader,
        &reader_actor(&reader),
    )
    .await;
    let rendered = super::headless::render(
        orch,
        RenderRequest {
            address,
            project_id: &project_id,
            row: &row,
            reader,
        },
        RenderLimits::default(),
        &PageReadAnswerer,
    )
    .await;
    let body = rendered_body(
        address,
        &owner,
        &row,
        latest,
        &rendered,
        badge.as_ref(),
        RenderLimits::default(),
    );
    match &rendered.outcome {
        RenderOutcome::Failed { .. }
        | RenderOutcome::Stopped { .. }
        | RenderOutcome::Refused { .. } => Err(body),
        RenderOutcome::Settled | RenderOutcome::Deadline { .. } => Ok(body),
    }
}

/// The footer line naming a declared badge: what the tab shows, or why it
/// shows no number.
fn badge_line(badge: &PageBadgeState, title: &str) -> String {
    let table = badge
        .scope
        .pointer("/tables/0")
        .and_then(Value::as_str)
        .unwrap_or("the declared table");
    match (badge.count, &badge.error) {
        (Some(count), _) if count > 0 => format!(
            "Badge: {} · {count} matching row(s) of `{table}` · {}",
            badge.label(title),
            badge.tone
        ),
        (Some(_), _) => format!("Badge: hidden · no matching rows of `{table}`"),
        (None, error) => format!(
            "Badge: hidden · the count failed: {}",
            badge_failure_excerpt(error.as_deref().unwrap_or("unknown"))
        ),
    }
}

/// The rendered page, then what it could not show, then where it came from.
fn rendered_body(
    address: &PageAddress,
    owner: &PageOwner,
    row: &PageRow,
    latest: i32,
    rendered: &RenderedPage,
    badge: Option<&PageBadgeState>,
    limits: RenderLimits,
) -> String {
    let uri = address.uri();
    let title = str_field(&row.data, "title").unwrap_or(&address.name);
    let mut sections: Vec<String> = Vec::new();
    match &rendered.outcome {
        RenderOutcome::Settled | RenderOutcome::Deadline { .. } => {
            // The page's text is agent-authored output headed for a model's
            // context: scrub it as the untrusted payload it is.
            let policy = cairn_common::security::sanitize::RedactionPolicy::default();
            let mut markdown = rendered.markdown.clone();
            cairn_common::security::sanitize::Sanitizer::structural(&policy)
                .text_in_place(&mut markdown);
            if markdown.trim().is_empty() {
                markdown = "_The page rendered no text._".to_string();
            }
            sections.push(markdown);
        }
        RenderOutcome::Failed { message }
        | RenderOutcome::Stopped { message }
        | RenderOutcome::Refused { message } => sections.push(message.clone()),
    }
    if !rendered.refused.is_empty() {
        let mut list = String::from("### Refused reads\n");
        for refusal in &rendered.refused {
            for line in refusal.lines() {
                let line: String = line.chars().take(500).collect();
                list.push_str(&format!("\n- {line}"));
            }
        }
        sections.push(list);
    }
    if !rendered.diagnostics.is_empty() {
        let mut list = String::from("### Diagnostics\n");
        for diagnostic in &rendered.diagnostics {
            list.push_str(&format!("\n- {diagnostic}"));
        }
        sections.push(list);
    }

    let owner = match owner {
        PageOwner::Thread { .. } => {
            format!(
                "thread `{}`",
                address
                    .thread_home()
                    .map(|home| home.path())
                    .unwrap_or_default()
            )
        }
        PageOwner::Node { .. } => format!("draft on {}", address.home_uri()),
    };
    let promoted = row.data.get("promoted").and_then(Value::as_bool) == Some(true);
    let seconds = rendered.elapsed.as_secs_f64();
    let render = match &rendered.outcome {
        RenderOutcome::Settled => format!(
            "rendered in {seconds:.1} s, {} reads · settled",
            rendered.reads
        ),
        RenderOutcome::Deadline { still_reading } => {
            let mut text = format!(
                "rendered at the {} s deadline, {} reads",
                limits.settle.as_secs(),
                rendered.reads
            );
            if !still_reading.is_empty() {
                let list: Vec<String> =
                    still_reading.iter().map(|uri| format!("`{uri}`")).collect();
                text.push_str(&format!("; still reading: {}", list.join(", ")));
            }
            text
        }
        RenderOutcome::Failed { .. } => {
            format!("failed after {seconds:.1} s, {} reads", rendered.reads)
        }
        RenderOutcome::Stopped { .. } => {
            format!("stopped after {seconds:.1} s, {} reads", rendered.reads)
        }
        RenderOutcome::Refused { .. } => "not rendered".to_string(),
    };
    let badge = badge.map_or_else(String::new, |badge| {
        format!("\n{}", badge_line(badge, title))
    });
    sections.push(format!(
        "---\nv{} of {latest} · written {} · {owner} · {} · {render}{badge}\nSource: {uri}?format=json · Call log: {uri}/log",
        row.version,
        crate::clock::age(row.updated_at),
        if promoted { "promoted" } else { "not promoted" },
    ));
    let mut out = sections.join("\n\n");
    out.push('\n');
    out
}

/// `.../pages`: the pages a thread (or, as drafts, an issue node) owns.
pub async fn read_pages(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> Result<String, String> {
    let address = PageAddress {
        project: project.to_string(),
        number,
        exec_seq,
        node_id: node_id.to_string(),
        name: String::new(),
    };
    let home = address.home_uri();
    let (owner, pages) = match list_owner_pages(db, &address).await {
        Ok(listed) => listed,
        Err(error) => return Err(error),
    };
    let project_id = if pages.iter().any(|(_, row)| row.data.get("badge").is_some()) {
        match crate::mcp::handlers::run_context::project_id_by_key(db, project).await {
            Ok(id) => id,
            Err(error) => return Err(error),
        }
    } else {
        String::new()
    };
    let reader = PageReader::for_request(orch, request).await;
    let actor = reader_actor(&reader);
    let mut out = format!("# Pages — {home}\n\n");
    if address.thread_home().is_none() {
        out.push_str(
            "Pages on an issue node are drafts: they render on the node and are never listed in the project's Pages index.\n\n",
        );
    }
    if pages.is_empty() {
        out.push_str(&format!(
            "No pages. Write one with mode `create` at {home}/pages/<name>.\n"
        ));
        return Ok(out);
    }
    for (name, row) in pages {
        let page = PageAddress {
            name: name.clone(),
            ..address.clone()
        };
        let uri = page.uri();
        let badge = evaluate_badge(
            orch,
            &BadgeSubject::of_page(&project_id, &page, &owner, &row),
            &reader,
            &actor,
        )
        .await;
        let title = str_field(&row.data, "title").unwrap_or(&name);
        let promoted = row.data.get("promoted").and_then(Value::as_bool) == Some(true);
        out.push_str(&format!(
            "- [{name}]({uri}) · {title}{} · v{} · {} · written {}{}\n",
            badge_suffix(badge.as_ref()),
            row.version,
            if promoted { "promoted" } else { "not promoted" },
            crate::clock::age(row.updated_at),
            badge_note(badge.as_ref()),
        ));
    }
    Ok(out)
}

fn actor_label(actor: &Value) -> String {
    match str_field(actor, "kind") {
        Some("human") => format!(
            "{} ({})",
            str_field(actor, "subject").unwrap_or("unknown"),
            str_field(actor, "issuer").unwrap_or("unknown issuer")
        ),
        Some("desktop_operator") => "the desktop operator".to_string(),
        Some("agent") => format!("agent {}", str_field(actor, "node").unwrap_or("unknown")),
        Some("client") => format!(
            "client {} ({})",
            str_field(actor, "label").unwrap_or("unknown"),
            str_field(actor, "uri").unwrap_or("unknown")
        ),
        Some("unattributed") => format!(
            "unattributed ({})",
            str_field(actor, "origin").unwrap_or("unknown")
        ),
        _ => "anonymous".to_string(),
    }
}

/// `.../pages/{name}/log`: what open frames of the page did, newest first.
pub async fn read_page_log(
    local: &LocalDb,
    db: &LocalDb,
    address: &PageAddress,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let limit = match limit(params, limits, LOG_DEFAULT_LIMIT, LOG_MAX_LIMIT) {
        Ok(limit) => limit,
        Err(error) => return Err(error),
    };
    let verb = match value(params, "verb") {
        None => None,
        Some(raw) => match PageCallVerb::parse(raw) {
            Some(verb) => Some(verb),
            None => {
                return Err(format!(
                    "verb must be read|subscribe|refresh|diag|navigation|write|service, not {raw}"
                ))
            }
        },
    };
    let outcome = match value(params, "outcome") {
        None => None,
        Some(raw) => match PageCallOutcome::parse(raw) {
            Some(outcome) => Some(outcome),
            None => return Err(format!("outcome must be ok|refused|error, not {raw}")),
        },
    };
    let uri = address.uri();
    match load_page(db, address, None).await {
        Ok(Some(_)) => {}
        Ok(None) => return Err(format!("No page at {uri}")),
        Err(error) => return Err(error),
    }
    let calls = match list_calls(local, &uri, limit, verb, outcome).await {
        Ok(calls) => calls,
        Err(error) => return Err(error),
    };
    let mut out = format!("# Call log — {uri}\n\n");
    if calls.is_empty() {
        out.push_str("No calls recorded.\n");
        return Ok(out);
    }
    out.push_str(&format!("{} call(s), newest first\n\n", calls.len()));
    for call in calls {
        let at = crate::clock::stamp(call.created_at / 1000).unwrap_or_default();
        out.push_str(&format!(
            "- {at} · {} · {} · v{} · viewer: {}\n",
            call.verb,
            call.outcome,
            call.page_version,
            actor_label(&call.actor)
        ));
        if !call.targets.is_empty() {
            let targets: Vec<String> = call.targets.iter().map(|t| format!("`{t}`")).collect();
            out.push_str(&format!("  targets: {}\n", targets.join(", ")));
        }
        if !call.detail.is_empty() {
            for line in call.detail.lines() {
                out.push_str(&format!("  > {line}\n"));
            }
        }
    }
    Ok(out)
}

/// `cairn://p/{project}/pages`: the project's Pages index.
pub async fn read_project_pages(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    db: &LocalDb,
    project: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let json = match wants_json(params, "pages") {
        Ok(json) => json,
        Err(error) => return Err(error),
    };
    let limit = match limit(params, limits, INDEX_DEFAULT_LIMIT, INDEX_MAX_LIMIT) {
        Ok(limit) => limit,
        Err(error) => return Err(error),
    };
    let project_id = match crate::mcp::handlers::run_context::project_id_by_key(db, project).await {
        Ok(id) => id,
        Err(error) => return Err(error),
    };
    let filter = PageIndexFilter {
        thread: value(params, "thread").map(str::to_string),
        search: value(params, "search").map(str::to_string),
        limit,
    };
    let pages = match list_project_pages(db, &project_id, &filter).await {
        Ok(pages) => pages,
        Err(error) => return Err(error),
    };
    let reader = PageReader::for_request(orch, request).await;
    let actor = reader_actor(&reader);
    let mut badges = Vec::with_capacity(pages.len());
    for page in &pages {
        let subject = BadgeSubject {
            project_id: &project_id,
            project_key: project,
            page_uri: page.uri.clone(),
            thread: Some((page.thread_home.clone(), &page.thread_id)),
            artifact_id: &page.artifact_id,
            version: page.version,
            badge: page.badge.as_ref(),
        };
        badges.push(evaluate_badge(orch, &subject, &reader, &actor).await);
    }
    if json {
        // The declaration stays the summary's own field; the evaluated count
        // rides beside it as `badgeState`, never folded into the declaration.
        let listed: Vec<Value> = pages
            .iter()
            .zip(&badges)
            .map(|(page, badge)| {
                let mut entry = serde_json::to_value(page).unwrap_or(Value::Null);
                if let (Some(entry), Some(badge)) = (entry.as_object_mut(), badge) {
                    entry.insert(
                        "badgeState".to_string(),
                        serde_json::to_value(badge).unwrap_or(Value::Null),
                    );
                }
                entry
            })
            .collect();
        return serde_json::to_string_pretty(&listed)
            .map_err(|error| format!("Failed to render pages: {error}"));
    }
    let mut out = format!("# Pages — {}\n\n", canonical(project));
    if pages.is_empty() {
        out.push_str("No promoted pages. A thread lists one by writing `promoted: true` on it.\n");
        return Ok(out);
    }
    for (page, badge) in pages.into_iter().zip(badges) {
        out.push_str(&format!(
            "- [{}]({}){} · {} · thread `{}` · v{} · updated {}{}\n",
            page.title,
            page.uri,
            badge_suffix(badge.as_ref()),
            page.name,
            page.thread_name,
            page.version,
            page.updated_at,
            badge_note(badge.as_ref()),
        ));
        if let Some(description) = page.description {
            out.push_str(&format!("  {description}\n"));
        }
    }
    Ok(out)
}

fn canonical(project: &str) -> String {
    cairn_uri::canonical_project(project)
}
