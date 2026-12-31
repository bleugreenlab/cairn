use super::{read_node_rows, read_task_rows};

use crate::common::{load_node_job, load_task_job, reject_query_params, visible_job_node_segment};
use crate::transcript::{
    finish_turn_rows, format_raw_transcript, format_transcript_digest_with, gather_single_event,
    gather_turn_rows, get_nth_run_id, grep_transcript_content, load_job_events_ordered,
    load_job_events_with_mode, parse_raw_transcript_format, render_single_event,
    transcript_from_rows, DigestCoordinate, DigestMeta, EventRow, RawTranscriptFormat,
};

use cairn_common::query::QueryParam;
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core::internal::resource_support::values::GrepWindow;
use cairn_core_base::storage::LocalDb;
use cairn_mcp::handlers::search::GrepPayload;
use cairn_models::continuation::DigestOptions;
use cairn_uri::{build_node_chat_uri, build_task_chat_uri};
use std::collections::HashMap;

async fn load_job_turn_numbers(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> HashMap<String, i32> {
    cairn_db::storage::address_lookup::job_turn_number_map(conn, job_id)
        .await
        .unwrap_or_default()
}

pub(super) fn chat_digest_options(
    resource: &str,
    params: &[QueryParam],
) -> Result<DigestOptions, String> {
    chat_digest_options_with(cairn_core::internal::clock::host(), resource, params)
}

pub(super) fn chat_digest_options_with(
    clock: &cairn_core::internal::clock::HostClock,
    resource: &str,
    params: &[QueryParam],
) -> Result<DigestOptions, String> {
    let leftover: Vec<QueryParam> = params
        .iter()
        .filter(|param| {
            !matches!(
                param.key.as_str(),
                "since" | "until" | "latest" | "offset" | "limit" | "messages" | "diffs"
            )
        })
        .cloned()
        .collect();
    if let Some(error) = reject_query_params(resource, &leftover) {
        return Err(error);
    }
    let bound = |key: &str, end_of_day: bool| {
        find_query_value(params, key)
            .map(|raw| {
                cairn_core::internal::clock::parse_time_bound(clock, key, raw.trim(), end_of_day)
            })
            .transpose()
    };
    Ok(DigestOptions {
        since: bound("since", false)?,
        until: bound("until", true)?,
        latest: matches!(find_query_value(params, "latest"), Some("true") | Some("1")),
        turn_offset: find_query_value(params, "offset").and_then(|value| value.parse().ok()),
        turn_limit: find_query_value(params, "limit").and_then(|value| value.parse().ok()),
        unabridged: matches!(find_query_value(params, "messages"), Some("full")),
        inline_diffs: matches!(find_query_value(params, "diffs"), Some("true") | Some("1")),
    })
}

struct LoadedChat {
    rows: Vec<EventRow>,
    turn_sequences: HashMap<String, i32>,
    base_uri: String,
    status: String,
}

impl LoadedChat {
    fn raw_uri(&self) -> String {
        format!("{}/raw", self.base_uri)
    }
}

async fn load_node_chat(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> Result<LoadedChat, String> {
    let read = read_node_rows(db, project_key, number, exec_seq, node_name, |conn, job| {
        Box::pin(async move {
            (
                visible_job_node_segment(conn, job).await,
                load_job_turn_numbers(conn, &job.id).await,
            )
        })
    });
    let (job, (visible_segment, turn_sequences)) = read.await?;
    let rows = load_job_events_ordered(db, &job.id)
        .await
        .map_err(|error| format!("Failed to read this node's transcript: {error}"))?;
    if rows.is_empty() {
        return Err("No runs found for this node.".to_string());
    }
    Ok(LoadedChat {
        rows,
        turn_sequences,
        base_uri: build_node_chat_uri(project_key, number, exec_seq, &visible_segment),
        status: job.status,
    })
}

pub(crate) async fn read_node_chat(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let opts = match chat_digest_options("node chat", params) {
        Ok(opts) => opts,
        Err(error) => return Err(error),
    };
    let chat = match load_node_chat(db, project_key, number, exec_seq, node_name).await {
        Ok(chat) => chat,
        Err(error) => return Err(error),
    };
    let meta = DigestMeta {
        label: node_name,
        project: project_key,
        coordinate: DigestCoordinate::Issue { number, exec_seq },
        status: &chat.status,
    };
    Ok(format_transcript_digest_with(
        &chat.rows,
        &chat.base_uri,
        &meta,
        &chat.turn_sequences,
        cairn_core::internal::clock::host(),
        &opts,
    ))
}

pub(crate) async fn grep_node_chat(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    params: &[QueryParam],
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    let opts = chat_digest_options("node chat", params)?;
    let chat = load_node_chat(db, project_key, number, exec_seq, node_name).await?;
    grep_transcript_content(
        &chat.rows,
        &chat.turn_sequences,
        cairn_core::internal::clock::host(),
        &opts,
        payload,
        &chat.raw_uri(),
    )
}

fn grep_turn_rows(
    rows: &[EventRow],
    turn_seq: i32,
    payload: &GrepPayload,
    raw_uri: &str,
) -> Result<GrepWindow, String> {
    let turn_sequences: HashMap<String, i32> = rows
        .iter()
        .filter_map(|row| row.turn_id.clone())
        .map(|turn_id| (turn_id, turn_seq))
        .collect();
    grep_transcript_content(
        rows,
        &turn_sequences,
        cairn_core::internal::clock::host(),
        &DigestOptions::default(),
        payload,
        raw_uri,
    )
}

pub(crate) async fn reseed_verbatim_baseline_bytes(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<i64>, String> {
    let event_rows = load_job_events_ordered(db, job_id)
        .await
        .map_err(|error| format!("the transcript could not be read: {error}"))?;
    if event_rows.is_empty() {
        return Ok(None);
    }
    Ok(Some(cairn_models::continuation::verbatim_bytes(
        &transcript_from_rows(&event_rows, "", &HashMap::new()),
    )))
}

pub(crate) async fn read_node_chat_raw(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let format = match parse_raw_transcript_format(params) {
        Ok(format) => format,
        Err(error) => return Err(error),
    };
    let job = match load_node_job(db, project_key, number, exec_seq, node_name).await {
        Ok(job) => job,
        Err(error) => return Err(error),
    };

    render_job_chat_raw(db, &job.id, format).await
}

pub(crate) async fn render_job_chat_raw(
    db: &LocalDb,
    job_id: &str,
    format: RawTranscriptFormat,
) -> Result<String, String> {
    let event_rows = match load_job_events_with_mode(
        db,
        job_id,
        cairn_core::transcripts::history::HistoryMode::Audit,
    )
    .await
    {
        Ok(rows) => rows,
        Err(error) => return Err(format!("Failed to read this node's transcript: {error}")),
    };
    if event_rows.is_empty() {
        return Ok(match format {
            RawTranscriptFormat::Markdown => "No runs found for this node.".to_string(),
            RawTranscriptFormat::Json => String::new(),
        });
    }

    Ok(format_raw_transcript(&event_rows, format))
}

pub(crate) async fn read_node_chat_turn(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    turn_seq: i32,
) -> Result<String, String> {
    match load_node_chat_turn(db, project_key, number, exec_seq, node_name, turn_seq).await {
        Ok(rows) => Ok(cairn_core::transcripts::format_transcript_full(
            &rows
                .iter()
                .map(EventRow::to_transcript_row)
                .collect::<Vec<_>>(),
        )),
        Err(error) => Err(error),
    }
}

pub(crate) async fn grep_node_chat_turn(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    turn_seq: i32,
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    let rows = load_node_chat_turn(db, project_key, number, exec_seq, node_name, turn_seq).await?;
    let raw_uri = format!(
        "{}/raw",
        build_node_chat_uri(project_key, number, exec_seq, node_name)
    );
    grep_turn_rows(&rows, turn_seq, payload, &raw_uri)
}

pub(crate) async fn load_node_chat_turn(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    turn_seq: i32,
) -> Result<Vec<EventRow>, String> {
    let label = node_name.to_owned();
    let hot_only = cairn_core_base::storage::events::history::HistoryReader::new(db).is_hot_only();
    let read = read_node_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        move |conn, job| {
            Box::pin(async move {
                let turn_id = job_turn_id(conn, &job.id, &label, turn_seq).await?;
                let gathered = gather_turn_rows(conn, &job.id, &turn_id, hot_only).await?;
                Ok::<_, String>((turn_id, gathered))
            })
        },
    );
    let (job, turn) = read.await?;
    let (turn_id, gathered) = turn?;
    let event_rows = finish_turn_rows(db, &job.id, &turn_id, gathered).await?;

    if event_rows.is_empty() {
        return Err(format!(
            "No events found for turn {} in node '{}'",
            turn_seq, node_name
        ));
    }
    Ok(event_rows)
}

async fn job_turn_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    label: &str,
    turn_seq: i32,
) -> Result<String, String> {
    use crate::transcript::{chat_turn_target, ChatTurnTarget};
    match chat_turn_target(conn, job_id, turn_seq).await? {
        ChatTurnTarget::Turn(turn_id) => Ok(turn_id),
        ChatTurnTarget::NoSession => Err("No session found for this node.".into()),
        _ => Err(format!("Turn {} not found for node '{}'", turn_seq, label)),
    }
}

pub(crate) async fn read_task_chat(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let opts = match chat_digest_options("task chat", params) {
        Ok(opts) => opts,
        Err(error) => return Err(error),
    };
    let chat = match load_task_chat(db, project_key, number, exec_seq, node_name, task_name).await {
        Ok(chat) => chat,
        Err(error) => return Err(error),
    };
    let meta = DigestMeta {
        label: task_name,
        project: project_key,
        coordinate: DigestCoordinate::Issue { number, exec_seq },
        status: &chat.status,
    };
    Ok(format_transcript_digest_with(
        &chat.rows,
        &chat.base_uri,
        &meta,
        &chat.turn_sequences,
        cairn_core::internal::clock::host(),
        &opts,
    ))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn grep_task_chat(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    params: &[QueryParam],
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    let opts = chat_digest_options("task chat", params)?;
    let chat = load_task_chat(db, project_key, number, exec_seq, node_name, task_name).await?;
    grep_transcript_content(
        &chat.rows,
        &chat.turn_sequences,
        cairn_core::internal::clock::host(),
        &opts,
        payload,
        &chat.raw_uri(),
    )
}

async fn load_task_chat(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
) -> Result<LoadedChat, String> {
    let read = read_task_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        |conn, parent_job, task_job| {
            Box::pin(async move {
                (
                    visible_job_node_segment(conn, parent_job).await,
                    load_job_turn_numbers(conn, &task_job.id).await,
                )
            })
        },
    );
    let (_, task_job, (parent_segment, turn_sequences)) = read.await?;
    let rows = load_job_events_ordered(db, &task_job.id)
        .await
        .map_err(|error| format!("Failed to read this task's transcript: {error}"))?;
    if rows.is_empty() {
        return Err("No runs found for this task.".to_string());
    }
    Ok(LoadedChat {
        rows,
        turn_sequences,
        base_uri: build_task_chat_uri(project_key, number, exec_seq, &parent_segment, task_name),
        status: task_job.status,
    })
}

pub(crate) async fn read_task_chat_raw(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    params: &[QueryParam],
) -> Result<String, String> {
    let format = match parse_raw_transcript_format(params) {
        Ok(format) => format,
        Err(error) => return Err(error),
    };
    let (_parent_job, task_job) =
        match load_task_job(db, project_key, number, exec_seq, node_name, task_name).await {
            Ok(resolved) => resolved,
            Err(error) => return Err(error),
        };

    let event_rows = match load_job_events_with_mode(
        db,
        &task_job.id,
        cairn_core::transcripts::history::HistoryMode::Audit,
    )
    .await
    {
        Ok(rows) => rows,
        Err(error) => return Err(format!("Failed to read this task's transcript: {error}")),
    };
    if event_rows.is_empty() {
        return Ok(match format {
            RawTranscriptFormat::Markdown => "No runs found for this task.".to_string(),
            RawTranscriptFormat::Json => String::new(),
        });
    }

    Ok(format_raw_transcript(&event_rows, format))
}

pub(crate) async fn read_task_chat_turn(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    turn_seq: i32,
) -> Result<String, String> {
    match load_task_chat_turn(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        turn_seq,
    )
    .await
    {
        Ok(rows) => Ok(cairn_core::transcripts::format_transcript_full(
            &rows
                .iter()
                .map(EventRow::to_transcript_row)
                .collect::<Vec<_>>(),
        )),
        Err(error) => Err(error),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn grep_task_chat_turn(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    turn_seq: i32,
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    let rows = load_task_chat_turn(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        turn_seq,
    )
    .await?;
    let raw_uri = format!(
        "{}/raw",
        build_task_chat_uri(project_key, number, exec_seq, node_name, task_name)
    );
    grep_turn_rows(&rows, turn_seq, payload, &raw_uri)
}

pub(crate) async fn load_task_chat_turn(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    turn_seq: i32,
) -> Result<Vec<EventRow>, String> {
    let hot_only = cairn_core_base::storage::events::history::HistoryReader::new(db).is_hot_only();
    let read = read_task_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        move |conn, _parent_job, task_job| {
            Box::pin(async move {
                let turn = task_turn_id(conn, &task_job.id, turn_seq).await;
                let gathered = match &turn {
                    TaskTurn::Found(id) => gather_turn_rows(conn, &task_job.id, id, hot_only)
                        .await
                        .map(Some),
                    _ => Ok(None),
                };
                (turn, gathered)
            })
        },
    );
    let (_, task_job, (turn, gathered)) = read.await?;
    let turn_id = match turn {
        TaskTurn::Found(turn_id) => turn_id,
        TaskTurn::NoSession => return Err("No session found for this task.".to_string()),
        TaskTurn::TurnMissing => {
            return Err(format!(
                "Turn {} not found for task '{}' in node '{}' of issue {}/{}",
                turn_seq, task_name, node_name, project_key, number
            ))
        }
    };

    let Some(gathered) = gathered? else {
        return Err("Task turn resolved without its rows".to_string());
    };
    let event_rows = finish_turn_rows(db, &task_job.id, &turn_id, gathered).await?;

    if event_rows.is_empty() {
        return Err(format!(
            "No events found for turn {} in task '{}' of node '{}' for issue {}/{}",
            turn_seq, task_name, node_name, project_key, number
        ));
    }
    Ok(event_rows)
}

enum TaskTurn {
    NoSession,
    TurnMissing,
    Found(String),
}

async fn task_turn_id(
    conn: &cairn_db::storage::TrackedConnection,
    task_job_id: &str,
    turn_seq: i32,
) -> TaskTurn {
    use crate::transcript::{chat_turn_target, ChatTurnTarget};
    match chat_turn_target(conn, task_job_id, turn_seq).await {
        Ok(ChatTurnTarget::Turn(turn_id)) => TaskTurn::Found(turn_id),
        Ok(ChatTurnTarget::NoSession) => TaskTurn::NoSession,
        _ => TaskTurn::TurnMissing,
    }
}

pub(crate) async fn read_node_chat_event(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    run_seq: i32,
    event_seq: i32,
) -> Result<String, String> {
    let hot_only = cairn_core_base::storage::events::history::HistoryReader::new(db).is_hot_only();
    let read = read_node_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        move |conn, job| {
            Box::pin(async move {
                let run_id = get_nth_run_id(conn, &job.id, run_seq).await;
                let hot = match &run_id {
                    Some(id) => gather_single_event(conn, id, event_seq, hot_only).await,
                    None => Ok(None),
                };
                (run_id, hot)
            })
        },
    );
    let (run_id, hot) = match read.await {
        Ok((_, (Some(run_id), hot))) => (run_id, hot),
        Ok((_, (None, _))) => {
            return Err(format!(
                "Run {} not found for node '{}'",
                run_seq, node_name
            ))
        }
        Err(error) => return Err(error),
    };

    render_single_event(db, &run_id, event_seq, hot).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_task_chat_event(
    db: &LocalDb,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: &str,
    run_seq: i32,
    event_seq: i32,
) -> Result<String, String> {
    let hot_only = cairn_core_base::storage::events::history::HistoryReader::new(db).is_hot_only();
    let read = read_task_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        move |conn, _parent_job, task_job| {
            Box::pin(async move {
                let run_id = get_nth_run_id(conn, &task_job.id, run_seq).await;
                let hot = match &run_id {
                    Some(id) => gather_single_event(conn, id, event_seq, hot_only).await,
                    None => Ok(None),
                };
                (run_id, hot)
            })
        },
    );
    let (run_id, hot) = match read.await {
        Ok((_, _, (Some(run_id), hot))) => (run_id, hot),
        Ok((_, _, (None, _))) => {
            return Err(format!(
                "Run {} not found for task '{}' in node '{}'",
                run_seq, task_name, node_name
            ))
        }
        Err(error) => return Err(error),
    };

    render_single_event(db, &run_id, event_seq, hot).await
}
