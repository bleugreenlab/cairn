use std::fmt::Write as _;

use cairn_common::query::QueryParam;
use cairn_core::internal::clock::{age, stamp};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::roadmaps::{
    self, Roadmap, RoadmapFilter, RoadmapStatus, Slice, SliceState, ThreadRef,
};
use cairn_db::storage::{DbResult, LocalDb, TrackedConnection};
use serde_json::{json, Value};

const LIST_DEFAULT: usize = 50;
const LIST_MAX: usize = 200;
const SEED_ROADMAPS: usize = 6;
const SEED_SLICES: usize = 6;

fn value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}

fn refuse_unknown(params: &[QueryParam], known: &[&str], what: &str) -> Result<(), String> {
    match params
        .iter()
        .find(|param| !known.contains(&param.key.as_str()))
    {
        Some(param) => Err(format!(
            "Unsupported query parameter for {what}: {} (accepted: {})",
            param.key,
            known.join(", ")
        )),
        None => Ok(()),
    }
}

fn wants_json(params: &[QueryParam]) -> Result<bool, String> {
    match value(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!(
            "Unsupported format `{other}`: expected format=json, or omit format for Markdown"
        )),
    }
}

async fn thread_filter(
    db: &LocalDb,
    project: &str,
    params: &[QueryParam],
    key: &str,
) -> Result<Option<String>, String> {
    let Some(raw) = value(params, key) else {
        return Ok(None);
    };
    let named = if raw.contains("://") {
        cairn_uri::parse_uri(raw)
            .as_ref()
            .and_then(cairn_uri::thread_root)
    } else {
        cairn_uri::parse_thread_mention(&format!("{project}/{raw}"))
    };
    let home = named
        .filter(|(named, _)| {
            cairn_uri::canonical_project(named) == cairn_uri::canonical_project(project)
        })
        .map(|(_, home)| home)
        .ok_or_else(|| {
            format!(
                "{key}={raw} is not a thread of this project; write cairn://p/{project}/t/<thread>"
            )
        })?;
    crate::threads::resolve_thread_id(db, project, &home)
        .await?
        .map(Some)
        .ok_or_else(|| format!("{key}={raw} names no thread"))
}

fn thread_json(target: &mut Value, role: &str, thread: &ThreadRef) {
    target[role] = thread.name.clone().into();
    target[format!("{role}Uri")] = thread.uri.clone().into();
    target[format!("{role}ThreadId")] = thread.id.clone().into();
}

fn roadmap_json(roadmap: &Roadmap) -> Value {
    let mut out = json!({
        "uri": roadmap.uri(),
        "id": roadmap.id,
        "slug": roadmap.slug,
        "title": roadmap.title,
        "goal": roadmap.goal,
        "status": roadmap.status,
        "idleAfterSeconds": roadmap.idle_after_seconds,
        "progress": roadmap.progress(),
        "stalled": roadmap
            .slices
            .iter()
            .filter(|slice| slice.state == SliceState::Ready && slice.owner_stalled_at.is_some())
            .count(),
        "createdAt": roadmap.created_at,
        "updatedAt": roadmap.updated_at,
        "endedAt": roadmap.ended_at,
    });
    thread_json(&mut out, "lead", &roadmap.lead);
    out
}

fn slice_json(roadmap: &Roadmap, slice: &Slice) -> Value {
    let mut out = json!({
        "id": slice.id,
        "slug": slice.slug,
        "title": slice.title,
        "description": slice.description,
        "seq": slice.seq,
        "state": slice.state,
        "after": roadmap.upstream_slugs(slice),
        "issues": slice.issues.iter().map(|issue| json!({
            "uri": issue.uri,
            "number": issue.number,
            "title": issue.title,
            "status": issue.status,
        })).collect::<Vec<_>>(),
        "droppedReason": slice.dropped_reason,
        "readySince": slice.ready_since,
        "readyNotifiedAt": slice.ready_notified_at,
        "ownerStalledAt": slice.owner_stalled_at,
        "leadEscalatedAt": slice.lead_escalated_at,
    });
    thread_json(&mut out, "owner", &slice.owner);
    out
}

pub(crate) fn progress_text(roadmap: &Roadmap) -> String {
    let progress = roadmap.progress();
    let mut parts = vec![format!("{}/{} done", progress.done, progress.total)];
    for (count, name) in [
        (progress.in_progress, "in progress"),
        (progress.ready, "ready"),
        (progress.blocked, "blocked"),
        (progress.dropped, "dropped"),
    ] {
        if count > 0 {
            parts.push(format!("{count} {name}"));
        }
    }
    parts.join(", ")
}

fn state_text(state: SliceState) -> &'static str {
    match state {
        SliceState::InProgress => "in progress",
        other => other.as_str(),
    }
}

pub(crate) async fn read_project_roadmaps(
    orch: &Orchestrator,
    project: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    refuse_unknown(
        params,
        &["status", "owner", "lead", "after", "limit", "format"],
        "project roadmaps",
    )?;
    let json = wants_json(params)?;
    let status = match value(params, "status") {
        None => Some(RoadmapStatus::Active),
        Some("all") => None,
        Some(status) => Some(RoadmapStatus::parse(status).map_err(|_| {
            format!("status `{status}` is not active, paused, done, closed or all")
        })?),
    };
    let limit = match value(params, "limit") {
        None => LIST_DEFAULT,
        Some(raw) => raw
            .parse::<usize>()
            .ok()
            .filter(|limit| *limit >= 1)
            .map(|limit| limit.min(LIST_MAX))
            .ok_or_else(|| format!("limit is a whole number from 1 to {LIST_MAX}"))?,
    };
    let db = orch.db.for_project(project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
    let filter = RoadmapFilter {
        status,
        lead_thread_id: thread_filter(&db, project, params, "lead").await?,
        owner_thread_id: thread_filter(&db, project, params, "owner").await?,
        after: value(params, "after").map(str::to_string),
        limit,
    };
    let (found, more) = roadmaps::list(&db, &project_id, filter)
        .await
        .map_err(|error| format!("Failed to read roadmaps: {error}"))?;
    let next = more
        .then(|| found.last().map(|roadmap| roadmap.slug.clone()))
        .flatten();
    if json {
        return Ok(json!({
            "roadmaps": found.iter().map(roadmap_json).collect::<Vec<_>>(),
            "after": next,
        })
        .to_string());
    }
    let shown = status.map_or("all", RoadmapStatus::as_str);
    let mut out = format!("# Roadmaps of {project} · {shown}\n\n");
    if found.is_empty() {
        out.push_str("None match.\n");
        return Ok(out);
    }
    for roadmap in &found {
        let _ = writeln!(
            out,
            "- [{}]({}) · {} · {} · led by [{}]({})",
            roadmap.title,
            roadmap.uri(),
            roadmap.status.as_str(),
            progress_text(roadmap),
            roadmap.lead.name,
            roadmap.lead.uri,
        );
    }
    if let Some(next) = next {
        let _ = writeln!(out, "\ncontinue: add after={next}");
    }
    Ok(out)
}

pub(crate) async fn read_roadmap(
    orch: &Orchestrator,
    project: &str,
    slug: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    refuse_unknown(params, &["format"], "a roadmap")?;
    let json = wants_json(params)?;
    let db = orch.db.for_project(project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
    let roadmap = roadmaps::load_by_slug(&db, &project_id, slug)
        .await
        .map_err(|error| format!("Failed to read the roadmap: {error}"))?
        .ok_or_else(|| {
            format!("No roadmap `{slug}` in {project}; cairn://p/{project}/roadmaps?status=all lists them")
        })?;
    if json {
        let mut document = roadmap_json(&roadmap);
        document["slices"] = roadmap
            .slices
            .iter()
            .map(|slice| slice_json(&roadmap, slice))
            .collect::<Vec<_>>()
            .into();
        return Ok(document.to_string());
    }
    Ok(render(&roadmap))
}

fn closed_note(thread: &ThreadRef) -> &'static str {
    if thread.active {
        ""
    } else {
        " (closed)"
    }
}

fn idle_text(seconds: i64) -> String {
    let hours = seconds as f64 / 3_600.0;
    format!("{} h", (hours * 100.0).round() / 100.0)
}

fn render(roadmap: &Roadmap) -> String {
    let mut out = format!("# {}\n\n{}\n\n", roadmap.title, roadmap.goal);
    let ended = roadmap
        .ended_at
        .map(|at| format!(" {}", age(at)))
        .unwrap_or_default();
    let _ = writeln!(out, "- **Status:** {}{ended}", roadmap.status.as_str());
    let _ = writeln!(out, "- **Progress:** {}", progress_text(roadmap));
    let _ = writeln!(
        out,
        "- **Lead:** [{}]({}){}",
        roadmap.lead.name,
        roadmap.lead.uri,
        closed_note(&roadmap.lead)
    );
    let _ = writeln!(
        out,
        "- **Idle window:** {}",
        idle_text(roadmap.idle_after_seconds)
    );
    out.push_str("\n## Slices\n");
    if roadmap.slices.is_empty() {
        out.push_str("\nNone yet.\n");
    }
    for slice in &roadmap.slices {
        let _ = writeln!(
            out,
            "\n### {} (`{}`) · {}\n",
            slice.title,
            slice.slug,
            state_text(slice.state)
        );
        if !slice.description.is_empty() {
            let _ = writeln!(out, "{}\n", slice.description);
        }
        let _ = writeln!(
            out,
            "- Owner: [{}]({}){}",
            slice.owner.name,
            slice.owner.uri,
            closed_note(&slice.owner)
        );
        if !slice.upstream.is_empty() {
            let upstream = slice
                .upstream
                .iter()
                .map(|index| &roadmap.slices[*index])
                .map(|upstream| format!("`{}` ({})", upstream.slug, state_text(upstream.state)))
                .collect::<Vec<_>>()
                .join(", ");
            let _ = writeln!(out, "- Waits on: {upstream}");
        }
        if slice.issues.is_empty() {
            out.push_str("- Issues: none attached\n");
        } else {
            for issue in &slice.issues {
                let _ = writeln!(
                    out,
                    "- Issue: [{}]({}) · {}",
                    issue.title, issue.uri, issue.status
                );
            }
        }
        if let Some(reason) = &slice.dropped_reason {
            let _ = writeln!(out, "- Dropped: {reason}");
        }
        for (label, at) in [
            ("Ready since", slice.ready_since),
            ("Owner reminded", slice.owner_stalled_at),
            ("Lead told", slice.lead_escalated_at),
        ] {
            if let Some(at) = at {
                let _ = writeln!(out, "- {label}: {}", age(at));
            }
        }
    }
    out
}

pub async fn set_roadmap_status_as_operator(
    orch: &Orchestrator,
    uri: &str,
    from: &str,
    status: &str,
    reason: Option<&str>,
) -> Result<(), String> {
    let Some(cairn_uri::CairnResource::ProjectRoadmap { project, slug }) =
        cairn_uri::parse_uri(uri)
    else {
        return Err(format!("{uri} is not a roadmap address"));
    };
    if RoadmapStatus::parse(status)? == RoadmapStatus::Done {
        return Err("a roadmap becomes done when its last slice lands".to_string());
    }
    let mut payload = json!({ "status": status });
    if let Some(reason) = reason.map(str::trim).filter(|reason| !reason.is_empty()) {
        payload["reason"] = reason.into();
    }
    let patch = roadmaps::RoadmapPatch {
        expected_status: Some(RoadmapStatus::parse(from)?),
        ..roadmaps::parse_patch(&payload)?
    };
    roadmaps::patch(
        orch,
        &project,
        &slug,
        &roadmaps::Actor::Operator,
        patch,
        false,
    )
    .await
    .map(drop)
}

pub(super) async fn dated_rows(
    conn: &TrackedConnection,
    ids: Vec<String>,
) -> DbResult<Vec<(String, String)>> {
    Ok(roadmaps::load_by_ids_conn(conn, ids)
        .await?
        .into_iter()
        .map(|roadmap| {
            let (verb, at) = match roadmap.ended_at {
                Some(at) => ("ended", at),
                None => ("last edited", roadmap.updated_at),
            };
            let dated = stamp(at)
                .map(|at| format!(", {verb} {at}"))
                .unwrap_or_default();
            let fact = format!(
                "{} · {} · {}{dated}",
                crate::status::label(&roadmap.title),
                roadmap.status.as_str(),
                progress_text(&roadmap)
            );
            (roadmap.id, fact)
        })
        .collect())
}

pub(crate) async fn seed_section(db: &LocalDb, thread_id: &str) -> String {
    let found = match roadmaps::load_for_thread(db, thread_id).await {
        Ok(found) => found,
        Err(error) => {
            return format!("## Roadmaps\n\n_Could not read this thread's roadmaps: {error}_\n\n")
        }
    };
    let mut entries = Vec::new();
    for roadmap in &found {
        let leads = roadmap.lead.id == thread_id;
        let owned: Vec<&Slice> = roadmap
            .slices
            .iter()
            .filter(|slice| {
                slice.owner.id == thread_id
                    && matches!(slice.state, SliceState::Ready | SliceState::InProgress)
            })
            .collect();
        if !leads && owned.is_empty() {
            continue;
        }
        let role = if leads { ", which you lead" } else { "" };
        let mut entry = format!(
            "- [{}]({}){role} · {}\n",
            roadmap.title,
            roadmap.uri(),
            progress_text(roadmap)
        );
        for slice in owned.iter().take(SEED_SLICES) {
            let since = match (slice.state, slice.ready_since) {
                (SliceState::Ready, Some(at)) => format!(" since {}", age(at)),
                _ => String::new(),
            };
            let _ = writeln!(
                entry,
                "  - yours, {}{since}: {} (`{}`)",
                state_text(slice.state),
                slice.title,
                slice.slug
            );
        }
        if owned.len() > SEED_SLICES {
            let _ = writeln!(entry, "  - and {} more of yours", owned.len() - SEED_SLICES);
        }
        entries.push(entry);
    }
    if entries.is_empty() {
        return String::new();
    }
    let hidden = entries.len().saturating_sub(SEED_ROADMAPS);
    entries.truncate(SEED_ROADMAPS);
    let mut out = format!("## Roadmaps\n\n{}", entries.concat());
    if hidden > 0 {
        let _ = writeln!(out, "- {hidden} more: `cairn:@/roadmaps`");
    }
    out.push('\n');
    out
}
