use cairn_core::execution::scheduler::fire_due_for_test as fire_due;
use cairn_core::execution::scheduler::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use chrono::DateTime;

mod tests {
    use super::*;

    fn orchestrator_with_config(db: LocalDb, config_dir: std::path::PathBuf) -> Orchestrator {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search));
        let services = Arc::new(TestServicesBuilder::new().build());
        crate::execution::armed(
            OrchestratorBuilder::new(
                db_state,
                services,
                config_dir,
                cairn_core::surface_testing::surface_ports(),
            )
            .provider_test_custody()
            .build(),
        )
    }

    #[tokio::test]
    async fn adding_an_account_notifies_supply_changed() {
        use cairn_core::credentials::{ApiProvider, ProviderAuth};

        let db = cairn_core_base::storage::migrated_test_db("scheduler-supply-changed.db").await;
        let config_dir = tempfile::tempdir().unwrap().keep().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let orch = orchestrator_with_config(db, config_dir);
        let supply_changed = orch.supply_changed();

        orch.add_account(
            ApiProvider::Anthropic,
            "Added".to_string(),
            ProviderAuth::ApiKey {
                value: "sk-ant-test".to_string(),
            },
            None,
        )
        .unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(1), supply_changed.notified())
            .await
            .expect("adding an account wakes the supply release pass");
    }

    #[tokio::test]
    async fn a_due_schedule_without_a_run_cannot_spin() {
        let db = cairn_core_base::storage::migrated_test_db("scheduler-no-run.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','PROJ','/tmp',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('thread','p','general','active','none',1,1);",
        )
        .await
        .unwrap();
        let orch = orchestrator_with_config(db, tempfile::tempdir().unwrap().keep());
        let schedule = cairn_core::internal::orchestrator::wakes::create_wake_schedule(
            &orch.db.local,
            "thread",
            300_000,
            "check later",
            "agent",
        )
        .await
        .unwrap();
        let now = DateTime::from_timestamp(schedule.anchor_at, 0).unwrap();
        for _ in 0..2 {
            let schedules = cairn_core::internal::orchestrator::wakes::load_active_wake_schedules(
                &orch.db.local,
            )
            .await
            .unwrap();
            assert!(schedules[0].due_at(now.timestamp()).is_some());
            let retry_delay = fire_due(&orch, &schedules, &[], now).await;
            assert_eq!(retry_delay, NO_PROGRESS_RETRY);
            assert!(
                !cairn_core::internal::orchestrator::wakes::fire_wake_schedule(
                    &orch,
                    &schedules[0],
                    now.timestamp(),
                )
                .await
                .unwrap(),
                "the due occurrence is still waiting for its first run"
            );
        }
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT COUNT(*) FROM runs", ())
                .await
                .unwrap(),
            Some(0)
        );
    }
}
