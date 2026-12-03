//! Latest persisted context-token observation.
use super::events::columns::reported_model;
use super::{DbResult, LocalDb, RowExt};
use cairn_domain::{ContextTokenEventSnapshot, ContextTokenState};
use serde_json::Value;
use std::sync::Arc;
use turso::params;

pub async fn get_latest_context_token_event(
    db: Arc<LocalDb>,
    session_id: &str,
) -> DbResult<Option<ContextTokenEventSnapshot>> {
    let session_id = session_id.to_string();
    db.query_opt(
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
                e.data,
                (SELECT i.data FROM events i
                  WHERE i.session_id = e.session_id
                    AND i.event_type = 'system:init'
                    AND i.parent_tool_use_id IS NULL
                  ORDER BY i.created_at DESC, i.sequence DESC
                  LIMIT 1) AS init_data,
                -- The latest result from the process the latest init started:
                -- an older process's result may describe another model.
                (SELECT r.data FROM events r
                  WHERE r.session_id = e.session_id
                    AND r.event_type LIKE 'result%'
                    AND r.parent_tool_use_id IS NULL
                    AND r.created_at >= COALESCE(
                        (SELECT MAX(i.created_at) FROM events i
                          WHERE i.session_id = e.session_id
                            AND i.event_type = 'system:init'
                            AND i.parent_tool_use_id IS NULL), 0)
                  ORDER BY r.created_at DESC, r.sequence DESC
                  LIMIT 1) AS result_data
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
        params![session_id],
        |row| {
            let db_model = row.opt_text(3)?;
            let data = row.text(10)?;
            let init_data = row.opt_text(11)?;
            let result_data = row.opt_text(12)?;
            // What the provider named the model as: at init, else on this event.
            let resolved_model = init_data
                .as_deref()
                .and_then(reported_model)
                .or_else(|| reported_model(&data));
            // The effective-model rule (the live path applies it through
            // `AgentProcessState::effective_model`): selected, else resolved.
            let model = db_model.or_else(|| resolved_model.clone());
            let model_usage = result_data
                .and_then(|data| serde_json::from_str::<Value>(&data).ok())
                .and_then(|data| data.pointer("/raw/modelUsage").cloned());
            Ok(ContextTokenEventSnapshot {
                run_id: row.text(0)?,
                session_id: row.text(1)?,
                backend: row.text(2)?.to_ascii_lowercase(),
                model,
                resolved_model,
                model_usage,
                input_tokens: row.opt_i64(4)?,
                cache_read_tokens: row.opt_i64(5)?,
                cache_create_tokens: row.opt_i64(6)?,
                output_tokens: row.opt_i64(7)?,
                thinking_tokens: row.opt_i64(8)?,
                captured_at: row.i64(9)?,
            })
        },
    )
    .await
}

/// The last model call's token estimate the session's latest top-level result
/// recorded (`raw.lastModelCallTokens`, which Antigravity's driver writes), as
/// an estimate with no window. For a session whose provider records no
/// measured counts on its turns' rows, which is when the caller asks.
pub async fn get_latest_context_estimate(
    db: Arc<LocalDb>,
    session_id: &str,
) -> DbResult<Option<ContextTokenState>> {
    let session_id = session_id.to_string();
    db.query_opt(
        "SELECT e.run_id,
                e.session_id,
                COALESCE(s.backend, 'claude'),
                j.model,
                CAST(json_extract(e.data, '$.raw.lastModelCallTokens') AS INTEGER),
                e.created_at
         FROM events e
         LEFT JOIN runs r ON r.id = e.run_id
         LEFT JOIN sessions s ON s.id = e.session_id
         LEFT JOIN jobs j ON j.id = COALESCE(r.job_id, s.job_id)
         WHERE e.session_id = ?1
           AND e.parent_tool_use_id IS NULL
           AND e.event_type LIKE 'result%'
           AND json_extract(e.data, '$.raw.lastModelCallTokens') IS NOT NULL
         ORDER BY e.created_at DESC, e.sequence DESC
         LIMIT 1",
        params![session_id],
        |row| {
            Ok(ContextTokenState {
                run_id: row.text(0)?,
                session_id: Some(row.text(1)?),
                backend: row.text(2)?.to_ascii_lowercase(),
                model: row.opt_text(3)?,
                used_tokens: row.i64(4)?,
                context_window: None,
                auto_compact_limit: None,
                reasoning_tokens: None,
                last_output_tokens: None,
                captured_at: row.i64(5)?,
                estimate: true,
            })
        },
    )
    .await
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
        // The last call's estimate, never the turn's cumulative share.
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

        // Exercise the existing public query path and the new model identity.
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

        // The model the CLI reported at init beats the one the token event
        // names; a subagent's init, though newer, is not the session's.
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
        // The only result so far carries no per-model report.
        assert_eq!(event.model_usage, None);

        // A result after the init carries the CLI's per-model report.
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

        // A later process's init makes that result an earlier process's.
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

        // The selected model wins over everything the provider reported.
        db.execute_script("UPDATE jobs SET model = 'job-pinned-model' WHERE id = 'ctx-job'")
            .await
            .unwrap();
        let event = get_latest_context_token_event(db, "ctx-session")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.model.as_deref(), Some("job-pinned-model"));
        // The selection does not hide what the provider resolved it to.
        assert_eq!(event.resolved_model.as_deref(), Some("init-model-2"));
    }
}
