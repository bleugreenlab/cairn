use super::file_mutations::{
    hash_file_target_uri, prepare_file_changes_with_snapshot, PreparedChange,
};
use super::handle_write_with_expected_hashes;
use super::is_change_tool_name;
use super::logical_snapshot;
use super::types::{
    build_failure, empty_change_report, resource_failure, AppliedChange, ChangeReport,
    IndexedChange,
};
use crate::mcp::handlers::target::{target_family, TargetFamily};
use crate::mcp::handlers::tool_use_correlation::Claim;
use crate::mcp::types::{ChangeMode, ChangePayload, McpCallbackRequest};
use crate::orchestrator::Orchestrator;
use crate::storage::RowExt;
use cairn_db::turso::params;
use cairn_uri::{build_transcript_event_uri, parse_transcript_event_uri, CairnResource};

#[derive(Debug, Clone)]
pub(super) struct ChangePreviewEvent {
    run_id: String,
    pub(super) sequence: i32,
    pub(super) tool_use_id: String,
    data: serde_json::Value,
    status: Option<String>,
    call: usize,
}

/// Whether a stored change tool-use input is preview-shaped — its tool result is
/// a preview report and it participates in the apply round-trip. An explicit
/// `preview` boolean wins; when it is absent (the case for a bare
/// `mode:"rename"` call, which defaults to the preview path without the agent
/// passing `preview:true`), a rename change item makes the call preview-shaped.
/// This is what lets the transcript-event matcher recognize a rename preview
/// even though `preview:true` is not literally in its input.
pub(super) fn input_is_preview_shaped(input: &serde_json::Value) -> bool {
    if let Some(explicit) = input.get("preview").and_then(|value| value.as_bool()) {
        return explicit;
    }
    input
        .get("changes")
        .and_then(|changes| changes.as_array())
        .map(|changes| {
            changes
                .iter()
                .any(|item| item.get("mode").and_then(|mode| mode.as_str()) == Some("rename"))
        })
        .unwrap_or(false)
}

fn tool_id(tool: &serde_json::Value) -> Option<&str> {
    tool.get("id")
        .or_else(|| tool.get("toolUseId"))
        .and_then(|value| value.as_str())
}

fn preview_calls(data: &serde_json::Value) -> impl Iterator<Item = (usize, &str)> {
    data.get("toolUses")
        .and_then(|uses| uses.as_array())
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, tool)| {
            let id = tool_id(tool)?;
            (is_change_tool_name(tool.get("name")?.as_str()?)
                && input_is_preview_shaped(tool.get("input")?))
            .then_some((index + 1, id))
        })
}

fn select_preview(
    run_id: &str,
    sequence: i32,
    data: serde_json::Value,
    status: Option<String>,
    select: impl Fn(usize, &str) -> bool,
) -> Option<ChangePreviewEvent> {
    let (call, tool_use_id) = {
        let mut matches = preview_calls(&data).filter(|(call, id)| select(*call, id));
        let (call, id) = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        (call, id.to_string())
    };
    Some(ChangePreviewEvent {
        run_id: run_id.to_string(),
        sequence,
        tool_use_id,
        data,
        status,
        call,
    })
}

pub(super) fn find_change_preview_in_assistant_rows(
    run_id: &str,
    rows: Vec<(i32, String)>,
    tool_use_id: &str,
) -> Option<ChangePreviewEvent> {
    rows.into_iter().find_map(|(sequence, data)| {
        select_preview(
            run_id,
            sequence,
            serde_json::from_str(&data).ok()?,
            None,
            |_, id| id == tool_use_id,
        )
    })
}

async fn find_current_change_event(
    orch: &Orchestrator,
    run_id: &str,
    tool_use_id: &str,
) -> Result<Option<ChangePreviewEvent>, String> {
    let run_id = run_id.to_string();
    let tool_use_id = tool_use_id.to_string();
    orch.db
        .local
        .read(|conn| {
            let run_id = run_id.clone();
            let tool_use_id = tool_use_id.clone();
            Box::pin(async move {
                // Live-only reader (no archival reconstruction): change-preview
                // matching runs during an active session, before teardown
                // rewrites events to coordinates. It never sees an archived row.
                let mut rows = conn
                    .query(
                        "SELECT sequence, data
                         FROM events
                         WHERE run_id = ?1 AND event_type = 'assistant'
                         ORDER BY sequence DESC",
                        (run_id.as_str(),),
                    )
                    .await?;
                let mut event_rows = Vec::new();
                while let Some(row) = rows.next().await? {
                    event_rows.push((row.i64(0)? as i32, row.text(1)?));
                }
                Ok(find_change_preview_in_assistant_rows(
                    &run_id,
                    event_rows,
                    &tool_use_id,
                ))
            })
        })
        .await
        .map_err(|e| e.to_string())
}

/// How long a preview waits for the assistant event carrying its own tool use
/// when the run has no message still streaming. The tool call reaches the host
/// over the MCP callback while the event arrives over the provider's output
/// stream, so neither is ordered against the other; this covers ordinary
/// persistence lag.
const PREVIEW_EVENT_GRACE: std::time::Duration = std::time::Duration::from_secs(2);
/// How long the wait may extend while the run still has an open message
/// stream. A provider can dispatch one tool use while later tool uses of the
/// same message are still streaming, and the Claude reader holds the finished
/// assistant event until the message's trailing usage arrives, so the event
/// lands only when the whole message ends.
const PREVIEW_EVENT_STREAM_CAP: std::time::Duration = std::time::Duration::from_secs(30);
const PREVIEW_EVENT_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// [`find_current_change_event`], waiting for the event to be persisted: for
/// [`PREVIEW_EVENT_GRACE`], and past it for as long as the run still has a
/// message streaming, up to [`PREVIEW_EVENT_STREAM_CAP`].
async fn await_current_change_event(
    orch: &Orchestrator,
    run_id: &str,
    request: &McpCallbackRequest,
) -> Result<Option<ChangePreviewEvent>, String> {
    let started = tokio::time::Instant::now();
    loop {
        let tool_use_id = match request.tool_use_id.clone() {
            Some(id) => Some(id),
            None => match correlate_preview_call(orch, request).await {
                Ok(Claim::One(id)) => Some(id),
                Ok(Claim::None) => None,
                Ok(Claim::Ambiguous(_)) => {
                    return Err("multiple unanswered preview calls have the same input".into());
                }
                Err(error) => {
                    log::warn!("Preview call correlation failed for run {run_id}: {error}");
                    return Err("its tool call could not be matched in the transcript".into());
                }
            },
        };
        if let Some(event) = match tool_use_id.as_deref() {
            Some(id) => find_current_change_event(orch, run_id, id)
                .await
                .map_err(|error| {
                    log::warn!("Preview event lookup failed for run {run_id}: {error}");
                    "its transcript event could not be read".to_string()
                })?,
            None => None,
        } {
            return Ok(Some(event));
        }
        let waited = started.elapsed();
        let keep_waiting = waited < PREVIEW_EVENT_GRACE
            || (waited < PREVIEW_EVENT_STREAM_CAP
                && run_has_open_message_stream(&orch.db.local, run_id).await);
        if !keep_waiting {
            return Ok(None);
        }
        tokio::time::sleep(PREVIEW_EVENT_POLL).await;
    }
}

/// MCP carries no provider tool-use id. Match the unanswered write in the
/// current turn, not the latest transcript event: another call's result may
/// already follow the assistant message containing this preview.
async fn correlate_preview_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Claim, String> {
    use crate::mcp::handlers::tool_use_correlation::{
        answered_or_actively_owned_ids, claim_from_events,
    };
    let run_id = request.run_id.as_deref().ok_or("Preview has no run")?;
    let db = &orch.db.local;
    let home = crate::mcp::handlers::run_context::lookup_home_uri(db, request).await?;
    let expected = super::replay::delivery_identity(request, &home)
        .ok_or("Preview input cannot be correlated")?;
    let closed = answered_or_actively_owned_ids(db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let run_id = run_id.to_string();
    let rows = db
        .read(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT e.data FROM events e
                 JOIN runs r ON r.id = e.run_id
                 JOIN jobs j ON j.id = r.job_id
                 WHERE e.run_id = ?1 AND e.event_type = 'assistant'
                   AND e.turn_id = j.current_turn_id
                 ORDER BY e.sequence DESC",
                        (run_id.as_str(),),
                    )
                    .await?;
                let mut data = Vec::new();
                while let Some(row) = rows.next().await? {
                    data.push(row.text(0)?);
                }
                Ok(data)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok(claim_from_events(&rows, &closed, |name, input| {
        super::replay::is_this_writes_call(name, input, &expected, &home)
    }))
}

async fn run_has_open_message_stream(db: &crate::storage::LocalDb, run_id: &str) -> bool {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT 1 FROM message_streams
                     WHERE run_id = ?1 AND status IN ('open', 'finalizing')
                     LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
    .unwrap_or(false)
}

/// The receipt is the pending record for this call, once its tool result lands.
async fn register_preview_event(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<(String, String), String> {
    let Some(run_id) = request.run_id.as_deref() else {
        return Err("the call carries no run to record it in".to_string());
    };
    let Some(event) = await_current_change_event(orch, run_id, request).await? else {
        return Err("its tool call did not appear in the transcript".to_string());
    };
    let Some(event_uri) = build_current_event_uri(&orch.db.local, run_id, event.sequence).await
    else {
        return Err("its transcript event has no address".to_string());
    };
    let apply_uri = preview_call_uri(&event_uri, event.call);
    Ok((event_uri, apply_uri))
}

fn preview_call_uri(event_uri: &str, call: usize) -> String {
    format!("{event_uri}?call={call}")
}

async fn update_preview_status(
    orch: &Orchestrator,
    run_id: &str,
    sequence: i32,
    status: &str,
    applied_at: Option<i64>,
) -> Result<(), String> {
    let run_id = run_id.to_string();
    let status = status.to_string();
    orch.db
        .local
        .write(|conn| {
            let run_id = run_id.clone();
            let status = status.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE events
                     SET change_preview_status = ?1, change_applied_at = COALESCE(?2, change_applied_at)
                     WHERE run_id = ?3 AND sequence = ?4",
                    params![status.as_str(), applied_at, run_id.as_str(), sequence as i64],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| e.to_string())
}

fn parse_apply_target(target: &str) -> Option<(CairnResource, i32, Option<usize>)> {
    let split = cairn_common::query::split_target_query(target).ok()?;
    let call = match split.params.as_slice() {
        [] if split.raw_query.is_none() => None,
        [selector] if selector.key == "call" => {
            let call = selector.value.parse().ok()?;
            if preview_call_uri(&split.identity, call) != target {
                return None;
            }
            Some(call)
        }
        _ => return None,
    };
    let resource = parse_transcript_event_uri(&split.identity)?;
    let event_seq = match resource {
        CairnResource::NodeChatEvent { event_seq, .. }
        | CairnResource::TaskChatEvent { event_seq, .. } => event_seq,
        _ => return None,
    };
    Some((resource, event_seq, call))
}

struct PreviewResult {
    data: String,
    sequence: i32,
    status: Option<String>,
}

async fn load_tool_result_for_event(
    orch: &Orchestrator,
    event: &ChangePreviewEvent,
) -> Result<Option<PreviewResult>, String> {
    let run_id = event.run_id.clone();
    let tool_use_id = event.tool_use_id.clone();
    let sequence = event.sequence;
    orch.db
        .local
        .read(|conn| {
            let run_id = run_id.clone();
            let tool_use_id = tool_use_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data, sequence, change_preview_status
                         FROM events
                         WHERE run_id = ?1 AND sequence > ?2 AND event_type IN ('user', 'tool_result')
                         ORDER BY sequence ASC",
                        params![run_id.as_str(), sequence as i64],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    let data = row.text(0)?;
                    let Ok(value) = serde_json::from_str::<serde_json::Value>(&data) else {
                        continue;
                    };
                    let matches_id = value
                        .get("toolUseId")
                        .or_else(|| value.get("tool_use_id"))
                        .and_then(|value| value.as_str())
                        .map(|id| id == tool_use_id)
                        .unwrap_or(false);
                    if matches_id {
                        let Some(data) = value
                            .get("toolResult")
                            .or_else(|| value.get("tool_result"))
                            .and_then(|value| value.as_str())
                        else {
                            return Ok(None);
                        };
                        return Ok(Some(PreviewResult {
                            data: data.to_owned(),
                            sequence: row.i64(1)? as i32,
                            status: row.opt_text(2)?,
                        }));
                    }
                }
                Ok(None)
            })
        })
        .await
        .map_err(|e| e.to_string())
}

/// The sequence of the assistant event in `run_id` that carries the tool use
/// `tool_use_id`: the transcript event a write call answers.
pub(super) async fn tool_use_event_sequence(
    db: &crate::storage::LocalDb,
    run_id: &str,
    tool_use_id: &str,
) -> Option<i32> {
    let (run_id, tool_use_id) = (run_id.to_string(), tool_use_id.to_string());
    db.read(|conn| {
        let (run_id, tool_use_id) = (run_id.clone(), tool_use_id.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT sequence, data FROM events
                     WHERE run_id = ?1 AND event_type = 'assistant' AND data LIKE ?2
                     ORDER BY sequence DESC",
                    params![run_id.as_str(), format!("%{tool_use_id}%")],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                let sequence = row.i64(0)? as i32;
                let Ok(data) = serde_json::from_str::<serde_json::Value>(&row.text(1)?) else {
                    continue;
                };
                let carries = data
                    .get("toolUses")
                    .and_then(|tools| tools.as_array())
                    .is_some_and(|tools| {
                        tools
                            .iter()
                            .any(|tool| tool_id(tool) == Some(tool_use_id.as_str()))
                    });
                if carries {
                    return Ok(Some(sequence));
                }
            }
            Ok(None)
        })
    })
    .await
    .ok()
    .flatten()
}

pub(crate) async fn build_current_event_uri(
    db: &crate::storage::LocalDb,
    run_id: &str,
    event_seq: i32,
) -> Option<String> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.id
                         FROM runs r
                         JOIN jobs j ON r.job_id = j.id
                         WHERE r.id = ?1
                         LIMIT 1",
                    (run_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let job_id = row.text(0)?;
            let Some(home_uri) = crate::jobs::queries::home_uri_for_job_conn(conn, &job_id).await?
            else {
                return Ok(None);
            };
            // The run's stored ordinal, the key its chat address resolves by.
            let mut run_seq_rows = conn
                .query("SELECT run_seq FROM runs WHERE id = ?1", (run_id.as_str(),))
                .await?;
            let Some(run_seq) = run_seq_rows
                .next()
                .await?
                .and_then(|row| row.opt_i64(0).ok().flatten())
            else {
                return Ok(None);
            };
            Ok(i32::try_from(run_seq)
                .ok()
                .and_then(|run_seq| build_transcript_event_uri(&home_uri, run_seq, event_seq)))
        })
    })
    .await
    .ok()
    .flatten()
}

pub(super) async fn preview_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &ChangePayload,
    effects: &super::file_mutations::ItemFileEffects,
    store: Option<&crate::resource_support::values::ResourceStorePlan>,
    scratch: &super::scratch::Plan,
) -> String {
    if payload
        .changes
        .iter()
        .any(|item| item.mode == ChangeMode::Apply)
    {
        return "Invalid payload: preview=true cannot be used with mode=apply".to_string();
    }

    let worktree = std::path::Path::new(&request.cwd);
    // Resolve only the immutable read coordinate: preview never reserves a write
    // or prepares/replays the branch, even while a batch owns its projection.
    let initial_snapshot = if payload.changes.iter().enumerate().any(|(index, change)| {
        !scratch.items.contains_key(&index)
            && matches!(target_family(&change.target), Ok(TargetFamily::File))
    }) {
        let resolution = match super::super::branch::resolve_current_for_read(orch, request).await {
            Ok(resolution) => resolution,
            Err(error) => return format!("Read authoritative logical head for preview: {error}"),
        };
        match logical_snapshot::load(&resolution, request, payload, true) {
            Ok(snapshot) => snapshot,
            Err(error) => return format!("Read authoritative logical head for preview: {error}"),
        }
    } else {
        Default::default()
    };
    let mut snapshot = initial_snapshot.clone();

    let mut applied = Vec::new();
    let mut target_hashes = Vec::new();
    if !scratch.items.is_empty() {
        let indices: Vec<_> = scratch.items.keys().copied().collect();
        let batch = match scratch
            .publish(
                orch,
                &indices,
                crate::node_scratch::put::PutOptions {
                    atomic: payload.atomic.unwrap_or(false),
                    dry_run: true,
                    expected_head_seq: None,
                },
            )
            .await
        {
            Ok(batch) => batch,
            Err(error) => return super::deny_change(&payload.changes, indices[0], error),
        };
        let failures: Vec<_> = indices
            .into_iter()
            .zip(batch.results)
            .filter_map(|(index, result)| {
                result
                    .err()
                    .map(|error| build_failure(index, &payload.changes[index], error).failure)
            })
            .collect();
        if !failures.is_empty() {
            let mut report = empty_change_report(Vec::new(), failures, None, false, true);
            report.preview = true;
            return serde_json::to_string(&report)
                .unwrap_or_else(|error| format!("Failed to serialize change report: {error}"));
        }
        target_hashes.extend(scratch.hash(Some(batch.head_seq)));
    }
    if payload.changes.iter().any(|item| {
        item.mode == ChangeMode::Rename
            && matches!(target_family(&item.target), Ok(TargetFamily::File))
    }) {
        target_hashes.push(logical_snapshot::hash_namespace(&initial_snapshot));
    }
    // Planned bytes also come from inputs no file hash covers (inherited
    // definitions, host packages); bind the preview to what it showed.
    if !effects.is_empty() {
        target_hashes
            .push(crate::resource_support::values::resource_file_effects_hash(effects).into());
    }
    // A store plan binds both the store commit it was made on and its bytes.
    if let Some(plan) = store {
        target_hashes.push(plan.effects_hash().into());
    }
    let mut index = 0;

    while index < payload.changes.len() {
        let item = &payload.changes[index];
        if scratch.items.contains_key(&index) {
            applied.push(super::scratch::report(index, item, true));
            index += 1;
            continue;
        }

        // Rename preview: compute the edit set read-only and report one entry per
        // edited file, pushing a target hash for every edited/moved path so the
        // apply round-trip's drift guard rejects a stale apply. A move's new path
        // hashes as "missing" on both preview and apply, so the guard still holds.
        if item.mode == ChangeMode::Rename
            && matches!(target_family(&item.target), Ok(TargetFamily::File))
        {
            let rename_result = match super::file_mutations::parse_rename_spec(worktree, item) {
                Ok((_route_file, spec, new_name)) => {
                    logical_snapshot::rename_sources(&snapshot, worktree).and_then(|files| {
                        crate::symbols::rename::compute_plan_from_files(&files, spec, &new_name)
                    })
                }
                Err(error) => Err(error),
            };
            let plan = match rename_result {
                Ok(plan) => plan,
                Err(error) => {
                    let failure = build_failure(index, item, error);
                    return serde_json::to_string(&empty_change_report(
                        applied,
                        vec![failure.failure],
                        failure.commit,
                        false,
                        true,
                    ))
                    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
                }
            };
            let rel = |path: &std::path::Path| -> String {
                path.strip_prefix(worktree)
                    .unwrap_or(path)
                    .to_string_lossy()
                    .replace('\\', "/")
            };
            for edit in &plan.file_edits {
                let src_target = format!("file:{}", rel(&edit.path));
                match hash_preview_target(&initial_snapshot, worktree, &src_target) {
                    Ok(hash) => target_hashes.push(hash),
                    Err(error) => {
                        let failure = build_failure(index, item, error);
                        return serde_json::to_string(&empty_change_report(
                            applied,
                            vec![failure.failure],
                            failure.commit,
                            false,
                            true,
                        ))
                        .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
                    }
                }
                let (target, summary) = match (&edit.new_content, &edit.move_to) {
                    (Some(_), Some(dest)) => {
                        let dest_target = format!("file:{}", rel(dest));
                        match hash_preview_target(&initial_snapshot, worktree, &dest_target) {
                            Ok(hash) => target_hashes.push(hash),
                            Err(error) => {
                                let failure = build_failure(index, item, error);
                                return serde_json::to_string(&empty_change_report(
                                    applied,
                                    vec![failure.failure],
                                    failure.commit,
                                    false,
                                    true,
                                ))
                                .unwrap_or_else(|e| {
                                    format!("Failed to serialize change report: {e}")
                                });
                            }
                        }
                        (
                            dest_target.clone(),
                            format!(
                                "Would apply R {src_target}\u{2192}{dest_target} ({} sites)",
                                edit.site_count
                            ),
                        )
                    }
                    (Some(_), None) => (
                        src_target.clone(),
                        format!("Would apply ~{src_target} ({} sites)", edit.site_count),
                    ),
                    (None, _) => (src_target.clone(), format!("Would apply -{src_target}")),
                };
                applied.push(AppliedChange {
                    index,
                    target,
                    mode: "rename".to_string(),
                    kind: "file".to_string(),
                    summary,
                    data: None,
                });
            }
            let (prepared, _, _) =
                super::file_mutations::prepare_rename_changes(worktree, index, &plan);
            update_snapshot(&mut snapshot, &prepared);
            index += 1;
            continue;
        }

        let family = match target_family(&item.target) {
            Ok(family) => family,
            Err(error) => {
                let failure = build_failure(index, item, error);
                return serde_json::to_string(&empty_change_report(
                    applied,
                    vec![failure.failure],
                    None,
                    false,
                    true,
                ))
                .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
            }
        };

        // A Workspace library item's planned effects are the whole answer: the
        // dry-run dispatcher would consult the checkout, not the store.
        if let Some(plan) = store.filter(|plan| plan.mutations.contains_key(&index)) {
            applied.push(super::workspace_store::planned(index, item, plan).into());
            index += 1;
            continue;
        }

        if family == TargetFamily::Resource {
            match orch
                .resources()
                .dispatch_change(orch, request, index, item, true, None)
                .await
            {
                Ok(change) => applied.push(change.into()),
                Err(failure) => {
                    let failure = resource_failure(failure);
                    return serde_json::to_string(&empty_change_report(
                        applied,
                        vec![failure.failure],
                        failure.commit,
                        false,
                        true,
                    ))
                    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
                }
            }
            match orch.resources().hash_target(orch, request, item).await {
                Ok(hash) => target_hashes.push(hash.into()),
                Err(error) => {
                    let failure = build_failure(index, item, error);
                    return serde_json::to_string(&empty_change_report(
                        applied,
                        vec![failure.failure],
                        failure.commit,
                        false,
                        true,
                    ))
                    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
                }
            }
            index += 1;
            continue;
        }

        let start = index;
        while index < payload.changes.len()
            && !scratch.items.contains_key(&index)
            && matches!(
                target_family(&payload.changes[index].target),
                Ok(TargetFamily::File)
            )
            && payload.changes[index].mode != ChangeMode::Rename
        {
            index += 1;
        }
        let batch = payload.changes[start..index]
            .iter()
            .enumerate()
            .map(|(offset, item)| IndexedChange {
                index: start + offset,
                item,
            })
            .collect::<Vec<_>>();

        // Preview never fences: resolve allowing escape so an out-of-worktree
        // crossing is reported in the change report rather than rejected.
        match prepare_file_changes_with_snapshot(worktree, &batch, true, snapshot.clone(), effects)
        {
            Ok((prepared, summaries)) => {
                for prepared_change in &prepared {
                    let change = &batch[prepared_change.change_pos()];
                    match hash_preview_target(
                        &initial_snapshot,
                        worktree,
                        prepared_change.target_uri(),
                    ) {
                        Ok(hash) => target_hashes.push(hash),
                        Err(error) => {
                            let failure = build_failure(change.index, change.item, error);
                            return serde_json::to_string(&empty_change_report(
                                applied,
                                vec![failure.failure],
                                failure.commit,
                                false,
                                true,
                            ))
                            .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
                        }
                    }
                }
                update_snapshot(&mut snapshot, &prepared);
                applied.extend(super::file_mutations::summarize_prepared_changes(
                    &batch, &prepared, &summaries, true,
                ));
            }
            Err(failure) => {
                return serde_json::to_string(&empty_change_report(
                    applied,
                    vec![failure.failure],
                    failure.commit,
                    false,
                    true,
                ))
                .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"));
            }
        }
    }

    // The preview itself succeeded; failing to register it for `mode:"apply"`
    // only costs the by-reference apply, so it is said plainly rather than
    // reported as a failed change.
    let (event_uri, apply_uri, apply_unavailable) = match register_preview_event(orch, request).await {
        Ok((event_uri, apply_uri)) => (Some(event_uri), Some(apply_uri), None),
        Err(reason) => (
            None,
            None,
            Some(format!(
                "This preview cannot be applied by reference because {reason}. Re-send this preview on its own to get an apply address, or re-send the same write without `preview` to make the change now."
            )),
        ),
    };

    serde_json::to_string(&ChangeReport {
        applied,
        failures: Vec::new(),
        unsettled: Vec::new(),
        commit: None,
        partial_success: false,
        transactional: true,
        preview: true,
        event_uri,
        apply_uri,
        apply_unavailable,
        target_hashes,
        // A preview applies nothing, so it is never a replay to suppress.
        replayed: None,
        held_publications: Vec::new(),
        advance_pending: None,
        blocking: None,
        adjustments: Vec::new(),
    })
    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"))
}

pub(super) async fn handle_apply_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &ChangePayload,
) -> Option<String> {
    if !payload
        .changes
        .iter()
        .any(|item| item.mode == ChangeMode::Apply)
    {
        return None;
    }
    if payload.preview.unwrap_or(false) {
        return Some("Invalid payload: preview=true cannot be used with mode=apply".to_string());
    }
    if payload.changes.len() != 1 || payload.changes[0].mode != ChangeMode::Apply {
        return Some("Invalid payload: mode=apply must be the only change item".to_string());
    }
    let Some(run_id) = request.run_id.as_deref() else {
        return Some("Invalid payload: mode=apply requires current run_id".to_string());
    };
    // Apply is the step that writes, so it — not the read-only preview — carries
    // the commit_msg that commits the landed edits. Without one, the message
    // is written from the previewed call's targets once it is loaded.
    let apply_commit_msg = payload.commit_msg.clone();
    let target = &payload.changes[0].target;
    let Some((address, event_seq, call)) = parse_apply_target(target) else {
        return Some("mode=apply requires the apply_uri returned by the preview.".to_string());
    };

    let Some(current_uri) = build_current_event_uri(&orch.db.local, run_id, event_seq).await else {
        return Some("Current run has no transcript event address".to_string());
    };
    if Some(address) != parse_transcript_event_uri(&current_uri) {
        let current_run_uri = current_uri
            .rsplit_once('/')
            .map_or(current_uri.as_str(), |(run, _)| run);
        return Some(format!(
            "mode=apply target {target} is not an event of this run ({current_run_uri}/…): a preview can be applied only in the run that made it. Preview again and apply the address it returns, or re-send the write without `preview`."
        ));
    }

    let event = match orch
        .db
        .local
        .read(|conn| {
            let run_id = run_id.to_string();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT data, change_preview_status
                         FROM events
                         WHERE run_id = ?1 AND sequence = ?2 AND event_type = 'assistant'
                         LIMIT 1",
                        params![run_id.as_str(), event_seq as i64],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(Err(Vec::new()));
                };
                let data = row.text(0)?;
                let status = row.opt_text(1)?;
                let value = serde_json::from_str::<serde_json::Value>(&data)
                    .map_err(|e| crate::storage::DbError::Row(e.to_string()))?;
                let calls = preview_calls(&value)
                    .map(|(call, _)| call)
                    .collect::<Vec<_>>();
                Ok(
                    select_preview(&run_id, event_seq, value, status, |index, _| {
                        call.is_none_or(|call| call == index)
                    })
                    .ok_or(calls),
                )
            })
        })
        .await
    {
        Ok(Ok(event)) => event,
        Ok(Err(calls)) if calls.is_empty() => {
            return Some("No pending change preview found for apply target".to_string());
        }
        Ok(Err(calls)) => {
            let previews = calls
                .into_iter()
                .map(|index| preview_call_uri(&current_uri, index))
                .collect::<Vec<_>>()
                .join(", ");
            let reason = if let Some(call) = call {
                format!("Call {call} is not a write preview in this event.")
            } else {
                "This event contains multiple write previews.".to_string()
            };
            return Some(format!("{reason} Preview targets: {previews}"));
        }
        Err(error) => return Some(format!("Failed to load preview event: {error}")),
    };

    let result = match load_tool_result_for_event(orch, &event).await {
        Ok(Some(result)) => result,
        Ok(None) => return Some("Preview tool result is not available yet".to_string()),
        Err(error) => return Some(format!("Failed to load preview result: {error}")),
    };
    let preview_report: ChangeReport = match serde_json::from_str(&result.data) {
        Ok(report) => report,
        Err(error) => return Some(format!("Preview result is not a change report: {error}")),
    };

    // New receipts are pending until their own tool result is marked applied or
    // stale. Legacy receipts used the assistant event as both address and state.
    let (status_seq, status) = if let Some(call) = call {
        let receipt = preview_report
            .apply_uri
            .as_deref()
            .and_then(parse_apply_target);
        if !matches!(receipt, Some((_, seq, Some(index))) if seq == event_seq && index == call) {
            return Some("No pending change preview found for apply target".to_string());
        }
        (
            result.sequence,
            result.status.as_deref().unwrap_or("pending"),
        )
    } else {
        (event.sequence, event.status.as_deref().unwrap_or("none"))
    };
    if status != "pending" {
        return Some(format!("Preview is not pending (status: {status})"));
    }

    let original_input = event.data["toolUses"][event.call - 1]["input"].clone();
    let mut original_payload: ChangePayload = match serde_json::from_value(original_input) {
        Ok(payload) => payload,
        Err(error) => return Some(format!("Stored preview payload is invalid: {error}")),
    };
    original_payload.preview = Some(false);
    // The apply call's commit_msg lands the edits; the stored preview carried
    // none (a preview writes nothing).
    let derived = apply_commit_msg.is_none();
    original_payload.commit_msg = apply_commit_msg.or_else(|| {
        cairn_common::change_validation::derived_commit_message(
            original_payload.changes.iter().map(|item| {
                (
                    item.target.as_str(),
                    Some(item.mode.as_str()),
                    item.payload.as_ref(),
                )
            }),
        )
    });
    let derived_note = derived
        .then(|| original_payload.commit_msg.clone())
        .flatten()
        .map(|message| {
            cairn_common::adjustment::Adjustment::new(
                "commit_msg",
                "absent",
                format!("\"{message}\""),
                "project file edits are committed; the message was derived from the previewed targets; pass commit_msg to word it yourself",
            )
        });

    // The transcript stores the resource call, while preview hashes name its
    // lowered files. Re-plan into a separate view for loading and hashing
    // those files; the apply itself is handed the original resource items so
    // its own planning re-derives their typed file effects. That planning runs
    // on the normalized items (a string `"true"` the planner would refuse is
    // already a boolean) and leaves out the ones normalization refused, so
    // this view is planned the same way or a valid preview fails to apply.
    let stored_value = match serde_json::to_value(&original_payload) {
        Ok(value) => value,
        Err(error) => {
            return Some(format!(
                "Failed to serialize stored preview payload: {error}"
            ))
        }
    };
    let normalized = super::normalize_write(orch, request, &stored_value).await;
    let mut lowered_payload: ChangePayload = match serde_json::from_value(normalized.payload) {
        Ok(payload) => payload,
        Err(error) => return Some(format!("Stored preview payload is invalid: {error}")),
    };
    let refused: Vec<usize> = normalized
        .refused
        .iter()
        .map(|failure| failure.index)
        .collect();
    super::home_targets::resolve(orch, request, &mut lowered_payload.changes).await;
    let mut effects_hash = None;
    let mut store_hash = None;
    match orch
        .resources()
        .plan_file_changes(orch, request, &lowered_payload.changes, false, &refused)
        .await
    {
        Ok(Some(plan)) => {
            effects_hash = Some(super::types::TargetHash::from(plan.effects_hash()));
            store_hash = plan
                .workspace
                .as_ref()
                .map(|store| super::types::TargetHash::from(store.effects_hash()));
            lowered_payload.changes = plan.changes;
        }
        Ok(None) => {}
        Err(error) => {
            return Some(format!(
                "Cannot apply project library preview: {}",
                error.error
            ))
        }
    }
    let snapshot = if preview_report
        .target_hashes
        .iter()
        .any(|hash| hash.kind == "file")
    {
        let resolution = match super::super::branch::resolve_current_for_read(orch, request).await {
            Ok(resolution) => resolution,
            Err(error) => {
                return Some(format!(
                    "Read authoritative logical head for apply: {error}"
                ))
            }
        };
        match logical_snapshot::load(&resolution, request, &lowered_payload, true) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Some(format!(
                    "Read authoritative logical head for apply: {error}"
                ))
            }
        }
    } else {
        Default::default()
    };

    let mut stale = Vec::new();
    for expected in &preview_report.target_hashes {
        let actual = if expected.kind == super::scratch::HASH_KIND {
            super::scratch::Plan::resolve(orch, request, &lowered_payload.changes)
                .await
                .map_err(|(_, error)| error)
                .and_then(|plan| {
                    plan.hash(None)
                        .ok_or_else(|| "no owned node scratch target remains".into())
                })
        } else if expected.kind == "logical-tree" {
            Ok(logical_snapshot::hash_namespace(&snapshot))
        } else if expected.kind == "resource-effects" {
            effects_hash
                .clone()
                .ok_or_else(|| "no project library effects are planned any more".to_string())
        } else if expected.kind == crate::resource_support::values::WORKSPACE_EFFECTS_KIND {
            store_hash.clone().ok_or_else(|| {
                "no Workspace configuration effects are planned any more".to_string()
            })
        } else if expected.kind == "file" {
            hash_preview_target(
                &snapshot,
                std::path::Path::new(&request.cwd),
                &expected.target,
            )
        } else {
            let item = lowered_payload
                .changes
                .iter()
                .find(|item| item.target == expected.target)
                .or_else(|| lowered_payload.changes.first());
            let Some(item) = item else {
                stale.push(format!("{}: missing original change", expected.target));
                continue;
            };
            orch.resources()
                .hash_target(orch, request, item)
                .await
                .map(Into::into)
        };
        match actual {
            Ok(actual) if actual == *expected => {}
            Ok(actual) => stale.push(format!(
                "{}: expected {} (exists={}), found {} (exists={})",
                expected.target, expected.hash, expected.exists, actual.hash, actual.exists
            )),
            Err(error) => stale.push(format!("{}: {error}", expected.target)),
        }
    }

    if !stale.is_empty() {
        let _ = update_preview_status(orch, &event.run_id, status_seq, "stale", None).await;
        return Some(format!(
            "Preview is stale; no changes applied:\n{}",
            stale.join("\n")
        ));
    }

    let first_file = lowered_payload.changes.iter().position(|item| {
        cairn_common::change_validation::classify_target(&item.target)
            == cairn_common::change_validation::TargetKind::File
    });
    let mut apply_request = request.clone();
    apply_request.payload = match serde_json::to_value(original_payload) {
        Ok(value) => value,
        Err(error) => {
            return Some(format!(
                "Failed to serialize stored preview payload: {error}"
            ));
        }
    };
    let result = Box::pin(handle_write_with_expected_hashes(
        orch,
        &apply_request,
        &preview_report.target_hashes,
    ))
    .await;
    if let Ok(report) = serde_json::from_str::<ChangeReport>(&result) {
        if report.failures.is_empty() {
            let now = chrono::Utc::now().timestamp();
            let _ =
                update_preview_status(orch, &event.run_id, status_seq, "applied", Some(now)).await;
        }
    }
    match (derived_note, first_file) {
        (Some(note), Some(index)) => Some(super::attach_adjustments(result, &[(index, note)])),
        _ => Some(result),
    }
}

/// Carry prepared logical effects forward across resource boundaries and renames
/// without performing the host writes that the apply interpreter may perform.
fn update_snapshot(snapshot: &mut logical_snapshot::LogicalSnapshot, prepared: &[PreparedChange]) {
    for change in prepared {
        match change {
            PreparedChange::Write {
                target_uri,
                content,
                outside_worktree: false,
                ..
            } => {
                snapshot.insert(target_uri.clone(), Some(content.clone()));
            }
            PreparedChange::Delete {
                target_uri,
                outside_worktree: false,
                ..
            } => {
                snapshot.insert(target_uri.clone(), None);
            }
            _ => {}
        }
    }
}

fn hash_preview_target(
    snapshot: &logical_snapshot::LogicalSnapshot,
    worktree: &std::path::Path,
    target: &str,
) -> Result<super::types::TargetHash, String> {
    // Only explicit host capabilities may consult disk, never a relative target
    // that failed logical validation.
    if target
        .strip_prefix("file:")
        .is_some_and(|path| std::path::Path::new(path).is_absolute())
    {
        hash_file_target_uri(worktree, target)
    } else {
        logical_snapshot::hash_target(snapshot, target)
    }
}
