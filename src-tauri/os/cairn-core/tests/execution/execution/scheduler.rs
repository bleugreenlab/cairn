use cairn_core::execution::scheduler::*;
use cairn_core::execution::scheduler::{
    fire_due_for_test as fire_due, fire_scheduled_recipe_for_test as fire_scheduled_recipe,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ScheduleConfig, ScheduleEvery};
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use chrono::{DateTime, Duration, Utc};
use chrono::{Datelike, TimeZone, Timelike};

mod tests {
    use super::*;
    use cairn_core::models::{ScheduleAt, ScheduleInterval, SchedulePeriod};

    #[test]
    fn test_calculate_interval_next_fire() {
        let now = Utc::now();
        let interval = ScheduleInterval {
            days: 0,
            hours: 0,
            minutes: 30,
        };

        let next = calculate_interval_next_fire(&interval, &now, None);
        assert!(next.is_some());
        let next = next.unwrap();
        assert!(next > now);
        assert!(next - now < Duration::minutes(31));
    }

    #[test]
    fn test_calculate_period_next_fire_hour() {
        let timezone = chrono_tz::UTC;
        let now = Utc::now().with_timezone(&timezone);
        let at = ScheduleAt {
            day: None,
            hour: 0,
            minute: 30,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Hour, &at, &now, &timezone);
        assert!(next.is_some());
        let next = next.unwrap();
        assert!(next > Utc::now());
    }

    #[test]
    fn daily_period_preserves_wall_clock_time_across_spring_dst() {
        let timezone = chrono_tz::America::Los_Angeles;
        let now = timezone
            .with_ymd_and_hms(2026, 3, 7, 10, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: None,
            hour: 9,
            minute: 0,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Day, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 3);
        assert_eq!(next.day(), 8);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 0);
    }

    #[test]
    fn weekly_period_preserves_wall_clock_time_across_fall_dst() {
        let timezone = chrono_tz::America::New_York;
        let now = timezone
            .with_ymd_and_hms(2026, 10, 31, 10, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: Some(0),
            hour: 9,
            minute: 0,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Week, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 11);
        assert_eq!(next.day(), 1);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 0);
    }

    #[test]
    fn weekly_period_uses_today_when_target_time_is_future() {
        let timezone = chrono_tz::America::Los_Angeles;
        let now = timezone
            .with_ymd_and_hms(2026, 6, 7, 8, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: Some(0),
            hour: 9,
            minute: 0,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Week, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 6);
        assert_eq!(next.day(), 7);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 0);
    }

    #[test]
    fn weekday_period_skips_weekend() {
        let timezone = chrono_tz::America::Los_Angeles;
        let now = timezone
            .with_ymd_and_hms(2026, 7, 3, 10, 0, 0)
            .single()
            .unwrap();
        let at = ScheduleAt {
            day: None,
            hour: 9,
            minute: 30,
        };

        let next = calculate_period_next_fire(&SchedulePeriod::Weekday, &at, &now, &timezone)
            .unwrap()
            .with_timezone(&timezone);

        assert_eq!(next.year(), 2026);
        assert_eq!(next.month(), 7);
        assert_eq!(next.day(), 6);
        assert_eq!(next.hour(), 9);
        assert_eq!(next.minute(), 30);
    }

    const SCHEDULE_RECIPE_YAML: &str = r#"cairnVersion: 1
name: Nightly
trigger: schedule
nodes:
- id: trigger-1
  type: trigger
  name: Trigger
  position: 0@0
  config:
    triggerType: schedule
    scope: issue
- id: builder-1
  type: agent
  name: Builder
  position: 0@100
  config:
    agent: build
edges:
- from: trigger-1@control-out
  to: builder-1@control-in
  type: control
- from: trigger-1@context-out
  to: builder-1@context-in
  type: context
"#;

    const BUILD_AGENT_MD: &str =
        "---\nname: Build\ndescription: builds\ntools: mcp__cairn__read\nmodels: [md]\n---\nDo work.\n";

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

    fn daily_config() -> ScheduleConfig {
        ScheduleConfig {
            every: ScheduleEvery::Period(SchedulePeriod::Day),
            at: Some(ScheduleAt {
                day: None,
                hour: 9,
                minute: 0,
            }),
            allow_catchup: false,
            catchup_window_hours: 0,
        }
    }

    fn scheduled_recipe(id: &str, key: &str, project_id: &str) -> ScheduledRecipe {
        ScheduledRecipe {
            id: id.to_string(),
            name: id.to_string(),
            project_id: project_id.to_string(),
            project_key: key.to_string(),
            schedule_config: daily_config(),
        }
    }

    #[test]
    fn due_at_fires_every_tied_recipe() {
        let fire = Utc::now();
        let batch = vec![
            (scheduled_recipe("a", "proj", "p"), fire),
            (scheduled_recipe("b", "proj", "p"), fire),
        ];

        let due = due_at(&batch, fire + Duration::seconds(1));
        assert_eq!(due.len(), 2, "both tied recipes fire on the same wake");

        assert!(
            due_at(&batch, fire - Duration::seconds(1)).is_empty(),
            "nothing fires before its instant"
        );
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
            let retry_delay = fire_due(&orch, &[], &schedules, &[], now).await;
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

    #[tokio::test]
    async fn last_scheduled_fire_is_scoped_per_project() {
        let db = cairn_core_base::storage::migrated_test_db("scheduler-dedupe.db").await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('pa', 'w', 'A', 'PROJA', '/tmp/a', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('pb', 'w', 'B', 'PROJB', '/tmp/b', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('ia', 'pa', 1, 'A', 'active', 'active', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES('ib', 'pb', 1, 'B', 'active', 'active', 'none', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, status, started_at, triggered_by)
             VALUES('ea', 'nightly', 'ia', 'running', 1000, 'schedule');
            INSERT INTO executions(id, recipe_id, issue_id, status, started_at, triggered_by)
             VALUES('eb', 'nightly', 'ib', 'running', 2000, 'schedule');
            ",
        )
        .await
        .unwrap();

        let orch = orchestrator_with_config(db, tempfile::tempdir().unwrap().keep());

        let ra = scheduled_recipe("nightly", "PROJA", "pa");
        let rb = scheduled_recipe("nightly", "PROJB", "pb");
        assert_eq!(last_scheduled_fire(&orch, &ra).await, Some(1000));
        assert_eq!(last_scheduled_fire(&orch, &rb).await, Some(2000));
    }

    #[tokio::test]
    async fn fire_creates_issue_and_schedule_execution() {
        let db = cairn_core_base::storage::migrated_test_db("scheduler-fire.db").await;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        std::fs::write(config_dir.join("agents/build.md"), BUILD_AGENT_MD).unwrap();
        std::fs::write(
            config_dir.join("recipes/nightly.yaml"),
            SCHEDULE_RECIPE_YAML,
        )
        .unwrap();
        let project_dir = root.join("project");
        std::fs::create_dir_all(&project_dir).unwrap();

        db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p', 'w', 'Project', 'proj', '{}', 1, 1);
            ",
            project_dir.display()
        ))
        .await
        .unwrap();

        let orch = orchestrator_with_config(db, config_dir);
        let recipe = ScheduledRecipe {
            id: "nightly".to_string(),
            name: "Nightly".to_string(),
            project_id: "p".to_string(),
            project_key: "proj".to_string(),
            schedule_config: daily_config(),
        };

        fire_scheduled_recipe(&orch, &recipe).await.unwrap();

        let issue_count = orch
            .db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM issues", ())
            .await
            .unwrap();
        assert_eq!(issue_count, Some(1));

        let (exec_issue, triggered_by) = orch
            .db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT issue_id, triggered_by FROM executions", ())
                        .await?;
                    let row = rows.next().await?.expect("one execution row");
                    Ok((row.opt_text(0)?, row.text(1)?))
                })
            })
            .await
            .unwrap();
        assert!(
            exec_issue.is_some(),
            "scheduled execution carries an issue_id"
        );
        assert_eq!(triggered_by, "schedule");

        let job_count = orch
            .db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM jobs", ())
            .await
            .unwrap();
        assert!(job_count.unwrap_or(0) >= 1, "the agent node produced a job");

        let last = last_scheduled_fire(&orch, &recipe).await;
        assert!(last.is_some(), "the fire is recorded for dedupe");
        let next = calculate_next_fire(&recipe.schedule_config, &get_timezone(), last)
            .expect("a next fire time");
        assert!(
            next > Utc::now(),
            "the schedule does not immediately re-fire"
        );
    }
}
