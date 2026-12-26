use cairn_common::query::QueryParam;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::tool_calls::{self, CallStatus, Caller, StoredPayload, ToolCall, Verb};
use serde_json::Value;

const LISTED: usize = 50;
const SUMMARY_CHARS: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Asked {
    List,
    Number(i32),
    Sent(String),
}

pub(crate) fn asked_of_collection(name: &str, params: &[QueryParam]) -> Result<Asked, String> {
    match params {
        [] => Ok(Asked::List),
        [only] if only.key == "sent" => {
            if cairn_uri::is_valid_write_id(&only.value) {
                Ok(Asked::Sent(only.value.clone()))
            } else {
                Err(format!(
                    "`sent={}` is not the id a call was sent with: a lost write's answer prints it, 1 to 128 letters, digits, `-` or `_`.",
                    only.value
                ))
            }
        }
        _ => Err(crate::common::reject_query_params(name, params)
            .unwrap_or_else(|| format!("Unsupported query for {name}."))),
    }
}

async fn home_of(db: &LocalDb, job_id: &str) -> Result<String, String> {
    cairn_core_base::jobs::queries::home_uri_for_job(db, job_id)
        .await
        .map_err(|error| format!("Could not resolve this job's home: {error}"))?
        .ok_or_else(|| "Could not resolve this job's home.".to_string())
}

fn unreadable(error: cairn_db::storage::DbError) -> String {
    format!("Could not read this job's calls: {error}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteName {
    Sent,
    SentOrToolUse,
}

pub(crate) async fn write_named(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    job_id: &str,
    id: &str,
    name: WriteName,
) -> Result<Option<(String, String)>, String> {
    let mut call = tool_calls::write_by_sent_id(db, job_id, id)
        .await
        .map_err(unreadable)?;
    if call.is_none() && name == WriteName::SentOrToolUse {
        call = tool_calls::write_by_tool_use(db, job_id, id)
            .await
            .map_err(unreadable)?;
    }
    let Some(call) = call else {
        return Ok(None);
    };
    let home = home_of(db, job_id).await?;
    let page = page(orch, db, project, &home, &call).await?;
    Ok(Some((format!("{home}/calls/{}", call.number), page)))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn read(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
    asked: Asked,
) -> Result<String, String> {
    let job_id =
        resolve_node_or_task_job_id_for_read(db, project, number, exec_seq, node_id, task_name)
            .await?;
    let home = home_of(db, &job_id).await?;
    let highest = tool_calls::highest_number(db, &job_id)
        .await
        .map_err(unreadable)?;
    let call = match asked {
        Asked::List => {
            let running = tool_calls::running(db, &job_id).await.map_err(unreadable)?;
            let calls = tool_calls::recent(db, &job_id, LISTED)
                .await
                .map_err(unreadable)?;
            return Ok(list(
                &home,
                task_name.unwrap_or(node_id),
                &running,
                &calls,
                highest,
            ));
        }
        Asked::Sent(id) => {
            let name = WriteName::Sent;
            if let Some((_, page)) = write_named(orch, db, project, &job_id, &id, name).await? {
                return Ok(page);
            }
            return match crate::node::write_outcome(db, &job_id, &id, name).await? {
                Some(outcome) => Ok(format!(
                    "Cairn holds no record of the call itself, but it holds its outcome.\n\n{outcome}"
                )),
                None => Err(crate::node::NO_WRITE_OUTCOME.to_string()),
            };
        }
        Asked::Number(call) => i64::from(call),
    };
    if let Some(recorded) = tool_calls::by_number(db, &job_id, call)
        .await
        .map_err(unreadable)?
    {
        return page(orch, db, project, &home, &recorded).await;
    }
    if let Some(request_id) = tool_calls::batch_of_call(db, &job_id, call)
        .await
        .map_err(unreadable)?
    {
        let handle = format!("{home}/calls/{call}");
        let run = crate::node::run_page(orch, db, project, &home, &job_id, (&request_id, &handle))
            .await?;
        return Ok(format!(
            "Call {call} has expired, so what it was asked is no longer kept. The record of what it ran remains.\n\n{run}"
        ));
    }
    Err(if call <= highest {
        format!(
            "Call {call} has expired: a `run`, or a call with an item that did not succeed, is kept 14 days, and any other 2. Its answer is still in the transcript at `{home}/chat`."
        )
    } else {
        format!(
            "No call {call} is recorded here; the newest is {highest}. Read `{home}/calls` for the ones it holds."
        )
    })
}

pub(super) async fn dated_receipt_rows(
    conn: &cairn_db::storage::TrackedConnection,
    ids: Vec<String>,
) -> cairn_db::storage::DbResult<Vec<(String, String)>> {
    use crate::status::{dated_fact, label};
    Ok(tool_calls::receipt_rows(conn, ids)
        .await?
        .into_iter()
        .map(|row| {
            let mut fact = format!("{} · owner {}", row.verb, label(&row.owner));
            if let Some(target) = row.target {
                fact.push_str(&format!(" · {target}"));
            }
            (
                row.id,
                dated_fact(fact, "received", Some(row.received_ms.div_euclid(1000))),
            )
        })
        .collect())
}

fn age(call: &ToolCall) -> String {
    let elapsed = (chrono::Utc::now().timestamp_millis() - call.received_ms).max(0) / 1000;
    match elapsed {
        0..=59 => format!("{elapsed}s ago"),
        60..=3599 => format!("{}m ago", elapsed / 60),
        3600..=86_399 => format!("{}h ago", elapsed / 3600),
        _ => format!("{}d ago", elapsed / 86_400),
    }
}

fn line(home: &str, call: &ToolCall) -> String {
    let started = match (call.caller, call.parent_number) {
        (Caller::Model, None) => String::new(),
        (Caller::Script, _) => " · from a script".to_string(),
        (_, Some(parent)) => format!(" · from call {parent}"),
        (Caller::Cell, None) => " · from a cell".to_string(),
    };
    format!(
        "- `{home}/calls/{}` {} · {} · {}{started} · {}\n",
        call.number,
        call.verb,
        call.status.as_str(),
        age(call),
        summary(call)
    )
}

fn list(home: &str, label: &str, running: &[ToolCall], calls: &[ToolCall], highest: i64) -> String {
    let mut out = format!("# Calls ({label})\n\n");
    if !running.is_empty() {
        out.push_str("## Running\n\n");
        for call in running {
            out.push_str(&line(home, call));
        }
        out.push_str("\nCancel one with an `action:\"cancel\"` patch on its address.\n\n");
    }
    if calls.is_empty() {
        out.push_str("No call this job made is still recorded.\n");
        return out;
    }
    out.push_str(&format!(
        "The newest {} of {highest}, only this job's own. Send one again with its verb and `from`.\n\n",
        calls.len()
    ));
    for call in calls {
        out.push_str(&line(home, call));
    }
    out
}

fn clipped(text: &str) -> String {
    let line = text.trim().lines().next().unwrap_or_default();
    if line.chars().count() <= SUMMARY_CHARS {
        return line.to_string();
    }
    format!("{}…", line.chars().take(SUMMARY_CHARS).collect::<String>())
}

fn item_label(verb: Verb, item: &Value) -> String {
    let field = |key: &str| item.get(key).and_then(Value::as_str);
    clipped(&match verb {
        Verb::Read => item.as_str().unwrap_or_default().to_string(),
        Verb::Write => format!(
            "{} {}",
            field("mode").unwrap_or("?"),
            field("target").unwrap_or("?")
        ),
        Verb::Run => ["description", "command", "target", "code"]
            .iter()
            .find_map(|key| field(key))
            .map_or_else(|| item.to_string(), str::to_string),
        Verb::Search => ["query", "pattern", "ast", "glob"]
            .iter()
            .find_map(|key| field(key))
            .unwrap_or_default()
            .to_string(),
    })
}

fn summary(call: &ToolCall) -> String {
    let Some(verb) = Verb::of_tool(&call.verb) else {
        return String::new();
    };
    match &call.payload {
        StoredPayload::Stored(payload) => {
            if payload.get("js").is_some() {
                return "JavaScript".to_string();
            }
            let items = payload
                .get(verb.items_key())
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or_default();
            match items {
                [] => "no items".to_string(),
                [only] => item_label(verb, only),
                [first, rest @ ..] => format!("{} (+{})", item_label(verb, first), rest.len()),
            }
        }
        StoredPayload::OnBatch(_) => format!("a batch, {} items", call.items.len().max(1)),
        StoredPayload::OverCap => format!("{} KiB, too large to keep", call.payload_bytes / 1024),
        StoredPayload::CarriedCredential => "withheld: it carried a credential".to_string(),
        StoredPayload::Quarantined(_) => "withheld by a disclosure incident".to_string(),
    }
}

async fn page(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    home: &str,
    call: &ToolCall,
) -> Result<String, String> {
    let mut out = format!(
        "# {home}/calls/{}\n\n{} · {} · {}",
        call.number,
        call.verb,
        call.status.as_str(),
        age(call)
    );
    if let Some(settled) = call.settled_ms {
        out.push_str(&format!(
            " · took {:.1}s",
            (settled - call.received_ms).max(0) as f64 / 1000.0
        ));
    }
    out.push_str("\n\n");
    if let Some(source) = &call.source_uri {
        out.push_str(&format!("Sent again from `{source}`.\n"));
    }
    match (call.caller, call.parent_number) {
        (Caller::Script, _) => out.push_str("Started by a script or the CLI.\n"),
        (_, Some(parent)) => {
            out.push_str(&format!("Started from `{home}/calls/{parent}`.\n"));
        }
        _ => {}
    }
    if let Some(request_id) = &call.batch_request_id {
        if !call.items.is_empty() {
            let items: Vec<_> = call
                .items
                .iter()
                .enumerate()
                .map(|(index, item)| format!("{index} {}", item.as_str()))
                .collect();
            out.push_str(&format!("Items: {}.\n", items.join(", ")));
        }
        let handle = format!("{home}/calls/{}", call.number);
        let run =
            crate::node::run_page(orch, db, project, home, &call.job_id, (request_id, &handle))
                .await?;
        out.push_str(&format!("\n{run}"));
        return Ok(out);
    }
    let verb = Verb::of_tool(&call.verb).ok_or("This call's verb is not one Cairn knows.")?;
    let payload = match &call.payload {
        StoredPayload::Stored(payload) => Ok(payload.clone()),
        StoredPayload::OnBatch(_) => return Ok(out),
        StoredPayload::OverCap => Err(format!(
            "What it asked for was {} KiB, over the {} KiB Cairn keeps, so only its size was recorded.",
            call.payload_bytes / 1024,
            tool_calls::PAYLOAD_CAP_BYTES / 1024
        )),
        StoredPayload::CarriedCredential => {
            Err("It was refused for carrying a credential, so what it asked for was not kept.".into())
        }
        StoredPayload::Quarantined(incident) => {
            Err(cairn_db::storage::quarantine::withheld_notice(incident))
        }
    };
    if verb == Verb::Write {
        let mut outcome =
            crate::node::write_outcome(db, &call.job_id, &call.id, WriteName::Sent).await?;
        if let (None, Some(tool_use_id)) = (&outcome, &call.tool_use_id) {
            let name = WriteName::SentOrToolUse;
            outcome = crate::node::write_outcome(db, &call.job_id, tool_use_id, name).await?;
        }
        if let Some(outcome) = outcome {
            out.push_str(&format!("\n## Outcome\n\n{outcome}"));
        }
    }
    let mut payload = match payload {
        Ok(payload) => payload,
        Err(why) => {
            out.push_str(&format!("\n{why}\n"));
            return Ok(out);
        }
    };
    strip_nulls(&mut payload);
    if let Some(items) = payload.get(verb.items_key()).and_then(Value::as_array) {
        out.push_str("\n## Items\n\n");
        for (index, item) in items.iter().enumerate() {
            let outcome = call
                .items
                .get(index)
                .map_or("no outcome", |item| item.as_str());
            out.push_str(&format!(
                "- {index} {outcome}: {}\n",
                item_label(verb, item)
            ));
        }
    }
    out.push_str("\n## Sent\n\n");
    match payload.get("js").and_then(Value::as_str) {
        Some(js) => out.push_str(&fenced("js", js)),
        None => {
            let json = serde_json::to_string_pretty(&payload).map_err(|error| error.to_string())?;
            out.push_str(&fenced("json", &json));
        }
    }
    if call.status != CallStatus::Open {
        let only = match call.status {
            CallStatus::Partial => ", only:\"failed\"",
            _ => "",
        };
        out.push_str(&format!(
            "\nSend it again with `{}({{from:\"{home}/calls/{}\"{only}}})`; `patch` edits what it sends.\n",
            call.verb, call.number
        ));
    }
    Ok(out)
}

fn strip_nulls(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.retain(|key, value| !value.is_null() && key != "scoped_tool");
            fields.values_mut().for_each(strip_nulls);
        }
        Value::Array(items) => items.iter_mut().for_each(strip_nulls),
        _ => {}
    }
}

fn fenced(language: &str, body: &str) -> String {
    let longest = body
        .split(|c| c != '`')
        .map(str::len)
        .max()
        .unwrap_or_default();
    let fence = "`".repeat(longest.max(2) + 1);
    format!("{fence}{language}\n{body}\n{fence}\n")
}
