use cairn_core::internal::orchestrator::models_aliases::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

mod tests {
    use super::*;
    use cairn_core::internal::orchestrator::models::testing::{
        bare_orchestrator, seed_alias_session,
    };

    async fn report(orch: &Orchestrator, name: &str, model: &str, at: i64, child: bool) {
        let child = if child { "'child'" } else { "NULL" };
        orch.db
            .local
            .execute_script(format!(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                parent_tool_use_id, created_at, reported_model, selected_model)
             VALUES ('{name}-event', '{name}-run', '{name}-session', 1, {at}, 'system:init', '{{}}',
                     {child}, {at}, '{model}', (SELECT model FROM jobs WHERE id = '{name}-job'));"
            ))
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn latest_report_wins_even_when_unknown_and_children_and_other_backends_do_not_count() {
        let orch = bare_orchestrator().await;
        orch.fleet.enter_test_admission();
        orch.turn_end_tails.set_inline(true);
        for (name, model, backend) in [
            ("old", "opus", "claude"),
            ("new", "opus", "CLAUDE"),
            ("other", "opus", "codex"),
            ("child", "opus", "claude"),
            ("named", "claude-opus-5-5", "claude"),
        ] {
            seed_alias_session(&orch, name, model, backend).await;
        }
        report(&orch, "old", "claude-opus-4-7", 100, false).await;
        report(&orch, "new", "unlisted-claude-checkpoint", 101, false).await;
        report(&orch, "other", "claude-opus-5-5", 103, false).await;
        report(&orch, "child", "claude-opus-5-5", 104, true).await;
        report(&orch, "named", "claude-opus-5-5", 105, false).await;
        let plan = orch
            .db
            .local
            .query_all(
                format!("EXPLAIN QUERY PLAN {LATEST_ALIAS_REPORT}"),
                params!["opus"],
                |row| row.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(plan.contains("idx_events_selected_model_init"), "{plan}");
        let resolutions = observations(&orch.db.local).await.unwrap();
        assert_eq!(resolutions.len(), 1);
        assert_eq!(resolutions[0].resolution.session_id, "new-session");
        assert_eq!(
            resolutions[0].resolution.reported,
            "unlisted-claude-checkpoint"
        );
        assert_eq!(resolutions[0].resolution.canonical, None);

        orch.db
            .local
            .execute("UPDATE jobs SET model = 'sonnet' WHERE id = 'new-job'", ())
            .await
            .unwrap();
        let after_edit = observations(&orch.db.local).await.unwrap();
        assert_eq!(after_edit.len(), 1);
        assert_eq!(after_edit[0].resolution.alias, "opus");
        assert_eq!(after_edit[0].resolution.session_id, "new-session");
        orch.db
            .local
            .execute("UPDATE events SET selected_model = NULL", ())
            .await
            .unwrap();
        assert!(
            observations(&orch.db.local).await.unwrap().is_empty(),
            "historical reports without immutable selection must not be guessed"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn newer_cli_init_expires_an_alias_and_archived_init_preserves_version() {
        let orch = bare_orchestrator().await;
        orch.fleet.enter_test_admission();
        orch.turn_end_tails.set_inline(true);
        seed_alias_session(&orch, "alias", "opus", "claude").await;
        seed_alias_session(&orch, "named", "claude-sonnet-5", "claude").await;
        let now = chrono::Utc::now().timestamp();
        orch.db.local.execute_script(format!(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                created_at, reported_model, selected_model)
             VALUES ('alias-init', 'alias-run', 'alias-session', 1, {now}, 'system:init',
                     '{{\"raw\":{{\"model\":\"claude-opus-4-7\",\"claude_code_version\":\"2.1.300\"}}}}',
                     {now}, 'claude-opus-4-7', 'opus'),
                    ('named-init', 'named-run', 'named-session', 1, {now}, 'system:init',
                     '{{\"raw\":{{\"model\":\"claude-sonnet-5\",\"claude_code_version\":\"2.1.311\"}}}}',
                     {now}, 'claude-sonnet-5', 'claude-sonnet-5'),
                    ('a-versionless-init', 'named-run', 'named-session', 2, {now}, 'system:init',
                     '{{}}', {now}, 'claude-sonnet-5', 'claude-sonnet-5');"
        )).await.unwrap();
        let resolutions = orch.read_claude_alias_resolutions().await.unwrap();
        assert_eq!(resolutions[0].cli_version.as_deref(), Some("2.1.300"));
        assert_eq!(
            resolutions[0].current_cli_version.as_deref(),
            Some("2.1.311")
        );
        assert_eq!(resolutions[0].canonical_at(now), None);
        assert!(resolutions[0]
            .provenance_at(now)
            .contains("CLI version changed"));

        let payload = br#"{"raw":{"model":"claude-opus-4-7","claude_code_version":"2.1.300"}}"#;
        let blob = cairn_db::storage::events::compress(payload).unwrap();
        orch.db
            .local
            .execute(
                "UPDATE events SET storage_mode = 'zstd', data = '{}', data_blob = ?1,
                               codec = ?2 WHERE id = 'alias-init'",
                params![blob, cairn_db::storage::events::CODEC_ZSTD_V1],
            )
            .await
            .unwrap();
        assert_eq!(
            init_version(&orch.db.local, "alias-run", 1)
                .await
                .unwrap()
                .as_deref(),
            Some("2.1.300")
        );
    }
}
