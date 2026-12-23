use cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read;
use cairn_core::internal::runs::batches::{detached, ledger};
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::address_numbers::{number_of, Numbered};
use cairn_db::storage::tool_calls::{self, CallStatus, StoredPayload, ToolCall, Verb};
use serde_json::Value;

const LISTED: usize = 50;
const SUMMARY_CHARS: usize = 100;

pub(crate) async fn read(
    db: &LocalDb,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    task_name: Option<&str>,
    call: Option<i32>,
) -> Result<String, String> {
    let job_id =
        resolve_node_or_task_job_id_for_read(db, project, number, exec_seq, node_id, task_name)
            .await?;
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, &job_id)
        .await
        .map_err(|error| format!("Could not resolve this job's home: {error}"))?
        .ok_or("Could not resolve this job's home.")?;
    let unreadable = |error| format!("Could not read this job's calls: {error}");
    let highest = tool_calls::highest_number(db, &job_id)
        .await
        .map_err(unreadable)?;
    let Some(call) = call else {
        let calls = tool_calls::recent(db, &job_id, LISTED)
            .await
            .map_err(unreadable)?;
        return Ok(list(&home, task_name.unwrap_or(node_id), &calls, highest));
    };
    match tool_calls::by_number(db, &job_id, i64::from(call))
        .await
        .map_err(unreadable)?
    {
        Some(call) => page(db, &home, &call).await,
        None if i64::from(call) <= highest => Err(format!(
            "Call {call} has expired: a call whose items all succeeded is kept 2 days, and any other 14. Its answer is still in the transcript at `{home}/chat`."
        )),
        None => Err(format!(
            "No call {call} is recorded here; the newest is {highest}. Read `{home}/calls` for the ones it holds."
        )),
    }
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

fn list(home: &str, label: &str, calls: &[ToolCall], highest: i64) -> String {
    let mut out = format!("# Calls ({label})\n\n");
    if calls.is_empty() {
        out.push_str("No call this job made is still recorded.\n");
        return out;
    }
    out.push_str(&format!(
        "The newest {} of {highest}, only this job's own. Send one again with its verb and `from`.\n\n",
        calls.len()
    ));
    for call in calls {
        out.push_str(&format!(
            "- `{home}/calls/{}` {} · {} · {} · {}\n",
            call.number,
            call.verb,
            call.status.as_str(),
            age(call),
            summary(call)
        ));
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

async fn page(db: &LocalDb, home: &str, call: &ToolCall) -> Result<String, String> {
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
    if let Some(batch) = &call.batch_request_id {
        let number = number_of(db, Numbered::RunBatch, None, batch).await?;
        out.push_str(&format!(
            "Ran as batch `{}`, which holds its output.\n",
            detached::batch_uri_under(home, number, batch)
        ));
    }
    let verb = Verb::of_tool(&call.verb).ok_or("This call's verb is not one Cairn knows.")?;
    let payload = match &call.payload {
        StoredPayload::Stored(payload) => Ok(payload.clone()),
        StoredPayload::OnBatch(batch) => match ledger::load_payload(db, batch).await? {
            ledger::StoredPayload::Stored { payload, .. } => {
                serde_json::to_value(payload).map_err(|error| error.to_string())
            }
            ledger::StoredPayload::OverCap { bytes } => Err(format!(
                "What the batch ran was {} KiB, over the {} KiB Cairn keeps, so only its size was recorded.",
                bytes / 1024,
                ledger::PAYLOAD_CAP_BYTES / 1024
            )),
            ledger::StoredPayload::Withheld { incident } => {
                Err(cairn_db::storage::quarantine::withheld_notice(&incident))
            }
            ledger::StoredPayload::Absent => {
                Err("What the batch ran is no longer kept.".to_string())
            }
        },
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
