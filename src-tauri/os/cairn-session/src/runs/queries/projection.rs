use super::history_error;
use crate::agent_process::stream::TranscriptEvent as StoredTranscriptEvent;
use crate::runs::read_tokens::ReadSegmentTokens;
use cairn_db::error::CairnError;
use cairn_db::storage::events::history::{BodyProjection, HistoryReader};
use cairn_db::storage::LocalDb;
use cairn_db::turso::params;
use cairn_domain::Event;

fn body_is_unrendered(event_type: &str) -> bool {
    UNRENDERED_EVENT_TYPES.contains(&event_type)
        || UNRENDERED_EVENT_TYPE_PREFIXES
            .iter()
            .any(|prefix| event_type.starts_with(prefix))
}

const UNRENDERED_EVENT_TYPES: &[&str] = &["user:seed", "system:init", "system:status"];
const UNRENDERED_EVENT_TYPE_PREFIXES: &[&str] = &["result:"];

fn unrendered_sql_predicate() -> String {
    UNRENDERED_EVENT_TYPES
        .iter()
        .map(|event_type| format!("event_type = '{event_type}'"))
        .chain(
            UNRENDERED_EVENT_TYPE_PREFIXES
                .iter()
                .map(|prefix| format!("event_type LIKE '{prefix}%'")),
        )
        .collect::<Vec<_>>()
        .join(" OR ")
}

pub(super) fn list_bodies() -> &'static BodyProjection {
    static BODIES: std::sync::OnceLock<BodyProjection> = std::sync::OnceLock::new();
    BODIES.get_or_init(|| {
        BodyProjection::new(
            &unrendered_sql_predicate(),
            body_is_unrendered,
            withhold_unrendered_body,
        )
    })
}

fn withhold_unrendered_body(event: &mut Event) {
    event.data = serde_json::json!({
        "eventType": event.event_type,
        "sessionId": event.session_id,
        "parentToolUseId": event.parent_tool_use_id,
        "bodyWithheld": true,
    })
    .to_string();
    event.storage_mode = None;
    event.content_commit = None;
    event.content_change_id = None;
    event.content_render_sha = None;
    event.data_blob = None;
    event.codec = None;
}

pub(super) async fn apply_lean_read_projection(
    db: &LocalDb,
    reader: &mut HistoryReader<'_>,
    events: &mut [Event],
) -> Result<(), CairnError> {
    if events.is_empty() {
        return Ok(());
    }

    let mut read_tool_paths: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    for event in events.iter() {
        if body_is_unrendered(&event.event_type) {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<StoredTranscriptEvent>(&event.data) else {
            continue;
        };
        if let Some(tool_uses) = parsed.tool_uses {
            for tool in tool_uses {
                if crate::runs::read_tokens::is_read_tool(&tool.name) {
                    read_tool_paths.insert(
                        tool.id,
                        crate::runs::read_tokens::extract_paths(&tool.input),
                    );
                }
            }
        }
    }

    #[derive(Clone)]
    struct Candidate {
        event_id: String,
        run_id: String,
        body: Option<String>,
        expected: Vec<String>,
        is_read: bool,
    }
    let mut candidates: Vec<Candidate> = Vec::new();
    for event in events.iter() {
        if event.event_type != "tool_result" {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<StoredTranscriptEvent>(&event.data) else {
            continue;
        };
        let (is_read, expected) = match parsed.tool_use_id.as_deref() {
            Some(id) => match read_tool_paths.get(id) {
                Some(paths) => (true, paths.clone()),
                None => (false, Vec::new()),
            },
            None => (false, Vec::new()),
        };
        candidates.push(Candidate {
            event_id: event.id.clone(),
            run_id: event.run_id.clone(),
            body: parsed.tool_result,
            expected,
            is_read,
        });
    }
    if candidates.is_empty() {
        return Ok(());
    }

    let candidate_ids: Vec<(String, String)> = candidates
        .iter()
        .map(|c| (c.run_id.clone(), c.event_id.clone()))
        .collect();
    let stored = reader
        .read_segments(&candidate_ids)
        .await
        .map_err(history_error)?;
    let mut segments_by_event: std::collections::HashMap<String, Vec<ReadSegmentTokens>> = stored
        .json
        .into_iter()
        .map(|(event_id, json)| {
            let segments = serde_json::from_str(&json).unwrap_or_default();
            (event_id, segments)
        })
        .collect();

    // WHY: Only this phase writes. A pack row's cache rows are frozen into its verified pack,
    // so a miss on one stays a miss rather than being backfilled.
    let backfill: Vec<Candidate> = candidates
        .into_iter()
        .filter(|c| {
            c.is_read
                && c.body.is_some()
                && !segments_by_event.contains_key(&c.event_id)
                && !stored.pack_runs.contains(&c.run_id)
        })
        .collect();
    if !backfill.is_empty() {
        let now = chrono::Utc::now().timestamp();
        let computed: std::collections::HashMap<String, Vec<ReadSegmentTokens>> = db
            .write(move |conn| {
                let backfill = backfill.clone();
                Box::pin(async move {
                    let mut computed: std::collections::HashMap<String, Vec<ReadSegmentTokens>> =
                        std::collections::HashMap::new();
                    for cand in backfill {
                        let body = cand.body.unwrap_or_default();
                        let meter =
                            crate::token_meters::meter_for_run_conn(conn, &cand.run_id).await?;
                        let segs = crate::runs::read_tokens::read_segment_tokens(
                            &body,
                            &cand.expected,
                            meter,
                        );
                        let total: i64 = segs.iter().map(|s| s.tokens).sum();
                        let json = serde_json::to_string(&segs).unwrap_or_default();
                        conn.execute(
                            "INSERT OR REPLACE INTO event_read_tokens
                                (event_id, segments_json, total_tokens, created_at)
                             VALUES (?1, ?2, ?3, ?4)",
                            params![cand.event_id.as_str(), json.as_str(), total, now],
                        )
                        .await?;
                        computed.insert(cand.event_id, segs);
                    }
                    Ok(computed)
                })
            })
            .await
            .map_err(CairnError::from)?;
        segments_by_event.extend(computed);
    }

    if segments_by_event.is_empty() {
        return Ok(());
    }

    for event in events.iter_mut() {
        if let Some(segs) = segments_by_event.get(&event.id) {
            event.data = strip_read_body(&event.data);
            event.read_segments = Some(segs.clone());
        }
    }
    Ok(())
}

fn strip_read_body(data: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(data) {
        Ok(mut value) => {
            if let Some(obj) = value.as_object_mut() {
                obj.insert("toolResult".to_string(), serde_json::Value::Null);
                obj.insert("bodyWithheld".to_string(), serde_json::Value::Bool(true));
            }
            serde_json::to_string(&value).unwrap_or_else(|_| data.to_string())
        }
        Err(_) => data.to_string(),
    }
}
