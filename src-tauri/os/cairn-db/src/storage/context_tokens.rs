use super::events::columns::{event_from_row, reported_model, EVENT_COLUMNS};
use super::events::history::HotRow;
use super::events::reconstruct_events_reporting;
use super::{DbResult, LocalDb, RowExt};
use crate::models::Event;
use cairn_domain::{ContextTokenEventSnapshot, ContextTokenState};
use serde_json::Value;
use std::sync::Arc;
use turso::params;

pub async fn get_latest_context_token_event(
    db: Arc<LocalDb>,
    session_id: &str,
) -> DbResult<Option<ContextTokenEventSnapshot>> {
    let session_id = session_id.to_string();
    let found = db
        .query_opt(
            format!(
                "SELECT e.run_id,
                e.session_id,
                COALESCE(s.backend, 'claude') AS backend,
                j.model,
                e.input_tokens,
                e.cache_read_tokens,
                e.cache_create_tokens,
                e.output_tokens,
                e.thinking_tokens,
                e.created_at,
                {}
         FROM events e
         LEFT JOIN runs r ON r.id = e.run_id
         LEFT JOIN sessions s ON s.id = e.session_id
         LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
         WHERE e.session_id = ?1
           AND e.parent_tool_use_id IS NULL
           AND e.event_type NOT LIKE 'result%'
           AND (
                e.input_tokens IS NOT NULL
             OR e.cache_read_tokens IS NOT NULL
             OR e.cache_create_tokens IS NOT NULL
             OR e.output_tokens IS NOT NULL
             OR e.thinking_tokens IS NOT NULL
           )
         ORDER BY e.created_at DESC, e.sequence DESC
         LIMIT 1",
                HotRow::columns(Some("e"))
            ),
            params![session_id.clone()],
            |row| {
                let snapshot = ContextTokenEventSnapshot {
                    run_id: row.text(0)?,
                    session_id: row.text(1)?,
                    backend: row.text(2)?.to_ascii_lowercase(),
                    model: row.opt_text(3)?,
                    resolved_model: None,
                    model_usage: None,
                    input_tokens: row.opt_i64(4)?,
                    cache_read_tokens: row.opt_i64(5)?,
                    cache_create_tokens: row.opt_i64(6)?,
                    output_tokens: row.opt_i64(7)?,
                    thinking_tokens: row.opt_i64(8)?,
                    captured_at: row.i64(9)?,
                };
                Ok((snapshot, HotRow::from_row_at(row, 10)?.event))
            },
        )
        .await?;
    let Some((mut snapshot, event)) = found else {
        return Ok(None);
    };
    let init = newest_top_level(&db, &session_id, "event_type = 'system:init'", 0).await?;
    // WHY: an older process's result may describe another model, so only a result from the process
    // the latest init started counts.
    let since = init.as_ref().map_or(0, |init| init.created_at);
    let result = newest_top_level(&db, &session_id, "event_type LIKE 'result%'", since).await?;

    snapshot.resolved_model = match payload(&db, init).await {
        Some(data) => reported_model(&data),
        None => None,
    };
    if snapshot.resolved_model.is_none() {
        snapshot.resolved_model = payload(&db, Some(event))
            .await
            .and_then(|data| reported_model(&data));
    }
    if snapshot.model.is_none() {
        snapshot.model = snapshot.resolved_model.clone();
    }
    snapshot.model_usage = payload(&db, result)
        .await
        .and_then(|data| serde_json::from_str::<Value>(&data).ok())
        .and_then(|data| data.pointer("/raw/modelUsage").cloned());
    Ok(Some(snapshot))
}

async fn newest_top_level(
    db: &LocalDb,
    session_id: &str,
    kind: &str,
    since: i64,
) -> DbResult<Option<Event>> {
    db.query_opt(
        format!(
            "SELECT {EVENT_COLUMNS} FROM events
              WHERE session_id = ?1 AND {kind} AND parent_tool_use_id IS NULL AND created_at >= ?2
              ORDER BY created_at DESC, sequence DESC LIMIT 1"
        ),
        params![session_id.to_string(), since],
        event_from_row,
    )
    .await
}

async fn payload(db: &LocalDb, event: Option<Event>) -> Option<String> {
    let (event, outcome) = reconstruct_events_reporting(db, vec![event?]).await.pop()?;
    if outcome.is_unreadable() {
        log::warn!(
            "context figures: archived event {} cannot be read",
            event.id
        );
        return None;
    }
    Some(event.data)
}

const ESTIMATE_PAGE: usize = 16;

pub async fn get_latest_context_estimate(
    db: Arc<LocalDb>,
    session_id: &str,
) -> DbResult<Option<ContextTokenState>> {
    let candidates = format!(
        "SELECT COALESCE(s.backend, 'claude'), j.model, {}
         FROM events e
         LEFT JOIN runs r ON r.id = e.run_id
         LEFT JOIN sessions s ON s.id = e.session_id
         LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
         WHERE e.session_id = ?1
           AND e.parent_tool_use_id IS NULL
           AND e.event_type LIKE 'result%'
           AND (COALESCE(e.storage_mode, 'full') <> 'full'
                OR json_extract(e.data, '$.raw.lastModelCallTokens') IS NOT NULL)
         ORDER BY e.created_at DESC, e.sequence DESC
         LIMIT ?2 OFFSET ?3",
        HotRow::columns(Some("e"))
    );
    let mut offset = 0;
    loop {
        let page = db
            .query_all(
                candidates.clone(),
                params![session_id.to_string(), ESTIMATE_PAGE as i64, offset as i64],
                |row| {
                    Ok((
                        row.text(0)?,
                        row.opt_text(1)?,
                        HotRow::from_row_at(row, 2)?.event,
                    ))
                },
            )
            .await?;
        let fetched = page.len();
        for (backend, model, event) in page {
            let (run_id, captured_at) = (event.run_id.clone(), event.created_at);
            // WHY: an unreadable newer row ends the search, because an older figure would be shown
            // as the current one.
            let Some(data) = payload(&db, Some(event)).await else {
                return Ok(None);
            };
            let Some(used_tokens) = last_model_call_tokens(&data) else {
                continue;
            };
            return Ok(Some(ContextTokenState {
                run_id,
                session_id: Some(session_id.to_string()),
                backend: backend.to_ascii_lowercase(),
                model,
                used_tokens,
                context_window: None,
                auto_compact_limit: None,
                reasoning_tokens: None,
                last_output_tokens: None,
                captured_at,
                estimate: true,
            }));
        }
        if fetched < ESTIMATE_PAGE {
            return Ok(None);
        }
        offset += fetched;
    }
}

fn last_model_call_tokens(data: &str) -> Option<i64> {
    let data: Value = serde_json::from_str(data).ok()?;
    let tokens = data.pointer("/raw/lastModelCallTokens")?;
    tokens
        .as_i64()
        .or_else(|| tokens.as_f64().map(|tokens| tokens as i64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_estimate_is_read_from_the_latest_result_that_recorded_one() {
        let db = Arc::new(crate::storage::migrated_test_db("context-estimate.db").await);
        db.execute_script(r#"
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p', 'w', 'P', 'P', '/tmp/p', 1, 1);
            INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
              VALUES('j', 'p', 'running', 'gemini-4-neon-high', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES('s', 'j', 'agy', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
              VALUES('r', 'p', 'j', 'exited', 's', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens)
              VALUES
                ('t1', 'r', 's', 1, 10, 'result:success', '{"raw":{"lastModelCallTokens":11358,"contextWindow":null}}', NULL, 10, 22964),
                ('t2', 'r', 's', 2, 20, 'result:success', '{"raw":{"lastModelCallTokens":11606,"contextWindow":null}}', NULL, 20, 5410),
                ('t3', 'r', 's', 3, 30, 'result:error', '{"raw":{"lastModelCallTokens":null}}', NULL, 30, NULL);
        "#).await.unwrap();
        let state = get_latest_context_estimate(db.clone(), "s")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.used_tokens, 11606);
        assert!(state.estimate);
        assert_eq!(state.context_window, None);
        assert_eq!(state.backend, "agy");
        assert_eq!(state.model.as_deref(), Some("gemini-4-neon-high"));
        assert!(get_latest_context_estimate(db, "other")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn latest_observation_excludes_results_children_and_empty_updates() {
        let db = Arc::new(crate::storage::migrated_test_db("context-tokens.db").await);
        db.execute_script(r#"
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('ctx-ws', 'Context', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('ctx-project', 'ctx-ws', 'Context', 'CTX', '/tmp/ctx', 1, 1);
            INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
              VALUES('ctx-job', 'ctx-project', 'running', NULL, 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES('ctx-session', 'ctx-job', 'CLAUDE', 'open', 1, 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
              VALUES('ctx-run', 'ctx-project', 'ctx-job', 'exited', 'ctx-session', 1, 1);
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at, input_tokens, cache_read_tokens, cache_create_tokens, output_tokens)
              VALUES
                ('old', 'ctx-run', 'ctx-session', 1, 10, 'assistant', '{}', NULL, 10, 999, NULL, NULL, NULL),
                ('latest', 'ctx-run', 'ctx-session', 2, 10, 'assistant', '{"raw":{"message":{"model":"persisted-model"}}}', NULL, 10, 7, 100, 20, 3),
                ('result', 'ctx-run', 'ctx-session', 3, 11, 'result:success', '{}', NULL, 11, 9999, NULL, NULL, NULL),
                ('child', 'ctx-run', 'ctx-session', 4, 12, 'assistant', '{}', 'tool', 12, 9999, NULL, NULL, NULL),
                ('empty', 'ctx-run', 'ctx-session', 5, 13, 'assistant', '{}', NULL, 13, NULL, NULL, NULL, NULL);
        "#).await.unwrap();

        let event: cairn_domain::ContextTokenEventSnapshot =
            crate::models::get_latest_context_token_event(db.clone(), "ctx-session")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(event.backend, "claude");
        assert_eq!(event.model.as_deref(), Some("persisted-model"));
        assert_eq!(event.captured_at, 10);
        assert_eq!(event.into_state(None).used_tokens, 130);
        assert!(
            get_latest_context_token_event(db.clone(), "another-session")
                .await
                .unwrap()
                .is_none()
        );

        db.execute_script(r#"
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
              VALUES
                ('init', 'ctx-run', 'ctx-session', 0, 9, 'system:init', '{"raw":{"model":"init-model"}}', NULL, 9),
                ('child-init', 'ctx-run', 'ctx-session', 6, 14, 'system:init', '{"raw":{"model":"child-model"}}', 'tool', 14);
        "#).await.unwrap();
        let event = get_latest_context_token_event(db.clone(), "ctx-session")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.model.as_deref(), Some("init-model"));
        assert_eq!(event.captured_at, 10);
        assert_eq!(event.model_usage, None);

        db.execute_script(
            r#"
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
              VALUES
                ('result-2', 'ctx-run', 'ctx-session', 7, 15, 'result:success',
                 '{"raw":{"modelUsage":{"init-model":{"contextWindow":1000000}}}}', NULL, 15),
                ('child-result', 'ctx-run', 'ctx-session', 8, 16, 'result:success',
                 '{"raw":{"modelUsage":{"child-model":{"contextWindow":200000}}}}', 'tool', 16);
        "#,
        )
        .await
        .unwrap();
        let event = get_latest_context_token_event(db.clone(), "ctx-session")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            event.model_usage,
            Some(serde_json::json!({"init-model": {"contextWindow": 1000000}}))
        );
        assert_eq!(event.resolved_model.as_deref(), Some("init-model"));

        db.execute_script(
            r#"
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                parent_tool_use_id, created_at)
              VALUES ('init-2', 'ctx-run', 'ctx-session', 9, 20, 'system:init',
                '{"raw":{"model":"init-model-2"}}', NULL, 20);
        "#,
        )
        .await
        .unwrap();
        let event = get_latest_context_token_event(db.clone(), "ctx-session")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.resolved_model.as_deref(), Some("init-model-2"));
        assert_eq!(event.model_usage, None);

        db.execute_script("UPDATE jobs SET model = 'job-pinned-model' WHERE id = 'ctx-job'")
            .await
            .unwrap();
        let event = get_latest_context_token_event(db, "ctx-session")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.model.as_deref(), Some("job-pinned-model"));
        assert_eq!(event.resolved_model.as_deref(), Some("init-model-2"));
    }
}
