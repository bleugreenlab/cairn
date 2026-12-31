use cairn_core::credentials::AccountHold;
use cairn_core::credentials::ProviderAccountHealth;
use cairn_core::execution::pacing::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ExecutionSnapshot, RecipeNodeType};
use cairn_core::models::{RecipeFile, RecipeSnapshot, TriggerContext, TriggerType};
use cairn_core_base::storage::RowExt;
use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};

fn snapshot(yaml: &str) -> ExecutionSnapshot {
    let recipe = RecipeFile::from_yaml(yaml)
        .expect("recipe parses")
        .into_recipe(None, Some("p".to_string()));
    ExecutionSnapshot::new(
        RecipeSnapshot {
            id: recipe.id.clone(),
            name: recipe.name.clone(),
            description: recipe.description.clone(),
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        Default::default(),
        Default::default(),
        TriggerContext {
            issue_id: Some("i".to_string()),
            project_id: "p".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    )
}

fn pruned(mut snapshot: ExecutionSnapshot) -> ExecutionSnapshot {
    let pr: Vec<String> = snapshot
        .recipe
        .nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Pr)
        .map(|node| node.id.clone())
        .collect();
    snapshot.recipe.nodes.retain(|node| !pr.contains(&node.id));
    snapshot
        .recipe
        .edges
        .retain(|edge| !pr.contains(&edge.source_node_id) && !pr.contains(&edge.target_node_id));
    snapshot
}

const REPORT: &str =
    include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/report.yaml");
const BUILD: &str =
    include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml");
const CHORE: &str =
    include_str!("../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml");

fn agent_id(snapshot: &ExecutionSnapshot) -> Option<String> {
    snapshot
        .recipe
        .nodes
        .iter()
        .find(|node| node.node_type == RecipeNodeType::Agent)
        .map(|node| node.id.clone())
}

#[test]
fn a_lone_agent_ending_in_a_report_is_paced_whatever_it_is_called() {
    let report = snapshot(REPORT);
    assert!(agent_id(&report).is_some());
    assert_eq!(is_paced_shape(&report), agent_id(&report));
    let renamed = snapshot(
        &REPORT
            .replace("name: Report\n", "name: Weekly digest\n")
            .replace("agent: report", "agent: my-digest-writer")
            .replace("artifactType: report", "artifactType: digest"),
    );
    assert_eq!(is_paced_shape(&renamed), agent_id(&renamed));
    assert!(is_paced_shape(&snapshot(
        cairn_core::execution::report_resolution::REPORT_RECIPE_YAML
    ))
    .is_some());
}

#[test]
fn shipping_graphs_stay_ordinary_with_or_without_their_pr() {
    for yaml in [BUILD, CHORE] {
        assert_eq!(is_paced_shape(&snapshot(yaml)), None);
        assert_eq!(is_paced_shape(&pruned(snapshot(yaml))), None);
    }
}

#[test]
fn an_action_or_routing_node_keeps_a_report_ordinary() {
    let mut with_action = snapshot(REPORT);
    let mut action = with_action.recipe.nodes[1].clone();
    action.id = "action-1".into();
    action.node_type = RecipeNodeType::Action;
    with_action.recipe.nodes.push(action);
    assert_eq!(is_paced_shape(&with_action), None);

    let mut two_agents = snapshot(REPORT);
    let mut second = two_agents.recipe.nodes[1].clone();
    second.id = "reporter-2".into();
    two_agents.recipe.nodes.push(second);
    assert_eq!(is_paced_shape(&two_agents), None);
}

const NOW: i64 = 10_000_000;
const HOUR: i64 = 3_600;

fn window(
    id: &str,
    scope: ProviderUsageScope,
    target: Option<&str>,
    used: f64,
    hours_to_reset: i64,
) -> ProviderUsageWindow {
    ProviderUsageWindow {
        id: id.into(),
        label: id.into(),
        scope,
        scope_target: target.map(str::to_string),
        used_percent: used,
        remaining_percent: 100.0 - used,
        resets_at: Some(NOW + hours_to_reset * HOUR),
        reset_at_text: None,
        window_duration_mins: match scope {
            ProviderUsageScope::Session => Some(300),
            _ => Some(WEEK_MINS),
        },
    }
}

fn weekly(used: f64, hours_to_reset: i64) -> ProviderUsageWindow {
    window(
        "weekly_all",
        ProviderUsageScope::Weekly,
        None,
        used,
        hours_to_reset,
    )
}

fn health(windows: Vec<ProviderUsageWindow>, measured_ago: i64) -> ProviderAccountHealth {
    ProviderAccountHealth {
        windows,
        captured_at: NOW,
        windows_captured_at: Some(NOW - measured_ago),
        ..Default::default()
    }
}

#[test]
fn an_account_is_behind_when_its_debited_week_still_projects_unused() {
    let behind = pace_reading(&health(vec![weekly(20.0, 84)], 60), None, NOW).unwrap();
    assert_eq!(behind.resets_at, NOW + 84 * HOUR);
    assert!(!behind.late);
    assert!((behind.unused_at_reset - 56.0).abs() < 0.01, "{behind:?}");

    let ahead = pace_reading(&health(vec![weekly(49.0, 84)], 60), None, NOW).unwrap_err();
    assert!(matches!(ahead, Refusal::Ahead { .. }), "{ahead:?}");
}

#[test]
fn the_target_is_strict_and_judged_after_the_debit() {
    let refused = pace_reading(&health(vec![weekly(47.4, 84)], 60), None, NOW).unwrap_err();
    assert!(matches!(refused, Refusal::Ahead { unused_at_reset } if unused_at_reset < 5.0));
}

#[test]
fn the_last_slice_of_a_week_takes_the_larger_debit() {
    let late = pace_reading(&health(vec![weekly(80.0, 6)], 60), None, NOW).unwrap();
    assert!(late.late);
    assert!((late.unused_at_reset - 12.888).abs() < 0.01, "{late:?}");
}

#[test]
fn stale_missing_blocked_and_weekless_readings_refuse() {
    let week = || vec![weekly(10.0, 84)];
    assert!(matches!(
        pace_reading(&health(week(), SAMPLE_MAX_AGE_SECS + 1), None, NOW),
        Err(Refusal::Stale { .. })
    ));
    assert!(pace_reading(&health(week(), SAMPLE_MAX_AGE_SECS), None, NOW).is_ok());

    let mut unmeasured = health(week(), 0);
    unmeasured.windows_captured_at = None;
    assert_eq!(
        pace_reading(&unmeasured, None, NOW),
        Err(Refusal::Unmeasured)
    );

    let mut blocked = health(week(), 0);
    blocked.blocked_until = Some(NOW + 60);
    assert_eq!(pace_reading(&blocked, None, NOW), Err(Refusal::Blocked));
    let mut held = health(week(), 0);
    held.held = Some(AccountHold {
        since: NOW,
        kind: cairn_core::credentials::AccountHoldKind::Credits,
        detail: String::new(),
    });
    assert_eq!(pace_reading(&held, None, NOW), Err(Refusal::Blocked));

    let session_only = health(
        vec![window("session", ProviderUsageScope::Session, None, 1.0, 2)],
        0,
    );
    assert_eq!(
        pace_reading(&session_only, None, NOW),
        Err(Refusal::NoWeeklyWindow)
    );
    let rolled_over = health(vec![weekly(10.0, -1)], 0);
    assert_eq!(
        pace_reading(&rolled_over, None, NOW),
        Err(Refusal::NoWeeklyWindow)
    );

    let mut nonsense = health(week(), 0);
    nonsense.windows[0].used_percent = f64::NAN;
    assert_eq!(
        pace_reading(&nonsense, None, NOW),
        Err(Refusal::InvalidReading)
    );
}

#[test]
fn a_scoped_week_binds_only_the_model_it_names() {
    let windows = vec![
        weekly(10.0, 84),
        window("session", ProviderUsageScope::Session, None, 99.0, 2),
        window(
            "weekly_scoped-opus",
            ProviderUsageScope::Weekly,
            Some("Opus"),
            49.0,
            84,
        ),
    ];
    assert!(pace_reading(&health(windows.clone(), 0), Some("sonnet"), NOW).is_ok());
    assert!(matches!(
        pace_reading(&health(windows, 0), Some("opus"), NOW),
        Err(Refusal::Ahead { .. })
    ));
}

#[test]
fn a_seven_day_rolling_window_is_a_week() {
    let codex = health(
        vec![window(
            "primary",
            ProviderUsageScope::RollingWindow,
            None,
            10.0,
            84,
        )],
        0,
    );
    assert!(pace_reading(&codex, None, NOW).is_ok());
}

#[test]
fn reset_jitter_is_the_same_week_and_a_replacement_is_not() {
    let reset = NOW + 84 * HOUR;
    assert!(same_window(Some(reset), Some(reset + 7)));
    assert!(same_window(Some(reset), None));
    assert!(!same_window(Some(reset), Some(reset + 2 * 24 * HOUR)));
}

fn set_queue_caps(orch: &Orchestrator, seats: Option<i32>, paced: Option<i32>) {
    orch.store_settings_unchecked_for_test(cairn_core::models::UpdateSettings {
        max_concurrent_executions: seats,
        max_paced_executions: paced,
        ..Default::default()
    });
    let settings = orch.get_settings();
    if let Some(seats) = seats {
        assert_eq!(settings.max_concurrent_executions, seats);
    }
    if let Some(paced) = paced {
        assert_eq!(settings.max_paced_executions, paced);
    }
}

async fn paced_fixture(used: f64) -> (Orchestrator, String) {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    paced_fixture_on(orch, used).await
}

async fn probed_fixture(
    used: f64,
) -> (
    Orchestrator,
    String,
    cairn_models::subscription::testing::TempHomes,
) {
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;
    let root = tempfile::tempdir().unwrap().keep();
    let config = root.join("config");
    std::fs::create_dir_all(&config).unwrap();
    let homes = cairn_models::subscription::testing::TempHomes::new(root.join("homes"));
    let db = LocalDb::open_migrated_for_test(root.join("orch.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        Arc::new(cairn_core_base::db::DbState::new(Arc::new(db), search)),
        Arc::new(
            cairn_core_base::services::testing::TestServicesBuilder::new()
                .with_clock(cairn_core_base::services::RealClock)
                .build(),
        ),
        config,
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(Arc::new(homes.clone()))
    .build();
    let (orch, account) = paced_fixture_on(orch, used).await;
    (orch, account, homes)
}

fn week_reading(
    orch: &Orchestrator,
    used: f64,
) -> cairn_models::types::usage::ProviderUsageSnapshot {
    let mut week = window("weekly_all", ProviderUsageScope::Weekly, None, used, 0);
    week.resets_at = Some(orch.services.clock.now() + 84 * HOUR);
    cairn_models::types::usage::ProviderUsageSnapshot {
        backend: "claude".into(),
        source: "claude_usage_oauth".into(),
        captured_at: orch.services.clock.now(),
        windows: vec![week],
        ..Default::default()
    }
}

async fn eventually(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    for _ in 0..1_500 {
        if holds().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("never happened: {what}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_reading_is_asked_for_once_and_the_work_is_judged_when_it_lands() {
    for case in ["old", "none", "no-week", "week-reset", "drained"] {
        let (orch, account, homes) = probed_fixture(10.0).await;
        homes.script_usage(week_reading(&orch, 10.0), None);
        let now = orch.services.clock.now();
        measure(&orch, &account, 10.0, 300);
        let mut paced = orch.provider_metadata().unwrap().unwrap();
        let health = paced.accounts[0].health.as_mut().unwrap();
        match case {
            "old" => health.windows_captured_at = Some(now - SAMPLE_MAX_AGE_SECS - 60),
            "none" => health.windows_captured_at = None,
            "no-week" => health.windows[0].window_duration_mins = Some(300),
            "week-reset" => health.windows[0].resets_at = Some(now - 60),
            _ => {
                orch.db
                    .local
                    .execute(
                        "INSERT INTO paced_account_drains(account_id, resets_at, drained_at)
                         VALUES(?1, NULL, ?2)",
                        (account.clone(), now - 60),
                    )
                    .await
                    .unwrap();
            }
        }
        orch.edit_provider_metadata(|metadata| {
            *metadata = paced;
            Ok(((), true))
        })
        .unwrap();

        for _ in 0..3 {
            cairn_core::execution::queue::read(&orch).await.unwrap();
        }
        assert_eq!(grant_of(&orch, "report").await, None, "{case}: no guess");
        eventually(case, async || grant_of(&orch, "report").await.is_some()).await;
        assert_eq!(homes.probe_count(), 1, "{case}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_reading_leaves_the_work_queued_and_is_not_repeated_at_once() {
    for drained in [false, true] {
        let (orch, account, homes) = probed_fixture(10.0).await;
        homes.script_usage(
            cairn_models::types::usage::ProviderUsageSnapshot::error(
                "claude",
                "claude_usage_oauth",
                "unreachable",
                None,
            ),
            None,
        );
        if drained {
            measure(&orch, &account, 10.0, 300);
            orch.db
                .local
                .execute(
                    "INSERT INTO paced_account_drains(account_id, resets_at, drained_at)
                     VALUES(?1, NULL, ?2)",
                    (account.clone(), orch.services.clock.now() - 60),
                )
                .await
                .unwrap();
        } else {
            measure(&orch, &account, 10.0, SAMPLE_MAX_AGE_SECS + 60);
        }
        cairn_core::execution::queue::read(&orch).await.unwrap();
        orch.db
            .local
            .execute(
                "UPDATE run_queue SET paced_note_at = paced_note_at - 60",
                (),
            )
            .await
            .unwrap();
        let noted_at = note_of(&orch, "report").await.1;
        assert!(noted_at.is_some());
        eventually("the probe", async || homes.probe_count() == 1).await;
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            note_of(&orch, "report").await.1,
            noted_at,
            "drained={drained}: a failed probe leaves the retry delay alone"
        );
        for _ in 0..2 {
            orch.db
                .local
                .execute("UPDATE run_queue SET paced_note_at = NULL", ())
                .await
                .unwrap();
            cairn_core::execution::queue::read(&orch).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
        assert_eq!(homes.probe_count(), 1, "one request inside the bound");
        let state = cairn_core::execution::queue::read(&orch).await.unwrap();
        assert_eq!(state.held_label("report").as_deref(), Some("Queued 1"));
        assert_eq!(grant_of(&orch, "report").await, None);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_on_pace_is_not_measured_again() {
    let (orch, _, homes) = probed_fixture(60.0).await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
    assert_eq!(homes.probe_count(), 0);
}

async fn paced_fixture_on(orch: Orchestrator, used: f64) -> (Orchestrator, String) {
    use cairn_core::execution::queue::testing::{seed_project, seed_stored_status};
    set_queue_caps(&orch, Some(1), None);
    let account = orch
        .add_account(
            cairn_core::credentials::ApiProvider::Anthropic,
            "Max".into(),
            cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap()
        .id;
    measure(&orch, &account, used, 0);
    let db = orch.db.local.clone();
    seed_project(&db).await;
    let report = snapshot(REPORT);
    let agent = agent_id(&report).unwrap();
    let report = serde_json::to_string(&report).unwrap().replace('\'', "''");
    for (n, id, job_status, turn_state) in [
        (1, "busy", "running", "running"),
        (2, "report", "pending", "complete"),
    ] {
        db.execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i-{id}','p',{n},'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('{id}','recipe-default','i-{id}','p','running',{n},1,'{report}');
             INSERT INTO jobs(id,execution_id,project_id,status,recipe_node_id,created_at,updated_at)
               VALUES('j-{id}','{id}','p','{job_status}','{agent}',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,account_id,created_at,updated_at)
               VALUES('s-{id}','j-{id}','claude','native-{id}','open',1,'{account}',1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-{id}','j-{id}','s-{id}','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-{id}','s-{id}','r-{id}','j-{id}',1,'{turn_state}','initial',1,1);
             UPDATE jobs SET current_turn_id='t-{id}', current_session_id='s-{id}' WHERE id='j-{id}';"
        ))
        .await
        .unwrap();
    }
    db.execute_script(
        "INSERT INTO provider_limit_holds(id,job_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
           VALUES('h-report','j-report','t-report','claude','queue','launch',1,1);",
    )
    .await
    .unwrap();
    seed_stored_status(&db).await;
    (orch, account)
}

fn measure(orch: &Orchestrator, account: &str, used: f64, ago: i64) {
    let now = orch.services.clock.now();
    let mut week = window("weekly_all", ProviderUsageScope::Weekly, None, used, 0);
    week.resets_at = Some(now + 84 * HOUR);
    orch.edit_provider_metadata(|metadata| {
        let row = metadata
            .accounts
            .iter_mut()
            .find(|row| row.id == account)
            .unwrap();
        row.health = Some(ProviderAccountHealth {
            windows: vec![week],
            captured_at: now,
            windows_captured_at: Some(now - ago),
            ..Default::default()
        });
        Ok(((), true))
    })
    .unwrap();
}

async fn grant_of(orch: &Orchestrator, execution: &str) -> Option<Grant> {
    orch.db
        .local
        .query_opt_text(
            "SELECT paced_grant FROM run_queue WHERE execution_id = ?1",
            (execution.to_string(),),
        )
        .await
        .unwrap()
        .map(|json| serde_json::from_str(&json).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_behind_account_paces_a_report_above_a_full_line_and_fences_its_delivery() {
    let (orch, account) = paced_fixture(10.0).await;
    let state = cairn_core::execution::queue::read(&orch).await.unwrap();
    assert!(
        state.runs("busy") && !state.runs("report"),
        "seats unchanged"
    );
    let report = state.item("report").unwrap();
    assert!(report.paced, "{state:?}");
    assert_eq!(state.held_label("report"), None);
    assert_eq!(cairn_core::execution::queue::recorded_state(report), None);
    let grant = grant_of(&orch, "report").await.unwrap();
    assert_eq!(grant.account_id.as_deref(), Some(account.as_str()));
    let (_lock, boundary) = cairn_core::execution::queue::displacement_boundary(&orch, "report")
        .await
        .unwrap();
    assert_eq!(boundary, None, "a paced entry is not displaced");
    drop(_lock);

    let refused = cairn_core::execution::queue::paced_delivery_fence(
        &orch,
        "report",
        "j-report",
        Some("t-report"),
        Some("another"),
    )
    .await
    .unwrap_err();
    assert!(refused.starts_with("Queued"), "{refused}");
    assert_eq!(
        grant_of(&orch, "report").await,
        None,
        "the grant is revoked"
    );
    assert!(!run_paced_origin(&orch, "r-report").await.unwrap());

    orch.db
        .local
        .execute(
            "UPDATE run_queue SET paced_note = NULL, paced_note_at = NULL",
            (),
        )
        .await
        .unwrap();
    measure(&orch, &account, 10.0, 0);
    orch.db
        .local
        .execute("DELETE FROM paced_account_drains", ())
        .await
        .unwrap();
    cairn_core::execution::queue::read(&orch).await.unwrap();
    let admitted = cairn_core::execution::queue::paced_delivery_fence(
        &orch,
        "report",
        "j-report",
        Some("t-report"),
        Some(&account),
    )
    .await
    .unwrap();
    assert_eq!(admitted, Admitted::Paced);
    assert!(run_paced_origin(&orch, "r-report").await.unwrap());
    assert_eq!(
        refuse_paced_actor(&orch, Some("r-report"))
            .await
            .unwrap_err(),
        PUBLICATION_REFUSED
    );
    refuse_paced_actor(&orch, None).await.unwrap();
    refuse_paced_actor(&orch, Some("r-busy")).await.unwrap();
    orch.db
        .local
        .execute(
            "UPDATE run_queue SET paced_grant = NULL, seat_place = 1",
            (),
        )
        .await
        .unwrap();
    assert!(run_paced_origin(&orch, "r-report").await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_task_start_is_held_once_its_parents_grant_is_out_of_bound() {
    let (orch, _) = paced_fixture(10.0).await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    let grant = grant_of(&orch, "report").await.unwrap().id;
    let db = orch.db.local.clone();
    db.execute_script(format!(
        "DELETE FROM provider_limit_holds WHERE id = 'h-report';
         UPDATE jobs SET status = 'running' WHERE id = 'j-report';
         UPDATE turns SET state = 'running', paced_grant_id = '{grant}' WHERE id = 't-report';
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-ordinary','s-report','r-report','j-report',0,'complete','initial',0,0);"
    ))
    .await
    .unwrap();
    file_task(&orch, "j-task", "t-report").await;
    file_task(&orch, "j-unpaced", "t-ordinary").await;
    cairn_core::execution::queue::testing::seed_stored_status(&db).await;
    let admitted =
        cairn_core::internal::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-task")
            .await
            .unwrap();
    assert_eq!(
        admitted, None,
        "a bound grant within the bound admits its task"
    );
    assert!(
        cairn_core::internal::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-unpaced")
            .await
            .unwrap()
            .is_some(),
        "a task an ordinary turn filed waits for a seat"
    );
    set_queue_caps(&orch, None, Some(0));
    let held = cairn_core::internal::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-task")
        .await
        .unwrap();
    assert!(held.is_some(), "a new task start waits for a seat");
    assert!(
        grant_of(&orch, "report").await.is_some(),
        "the running root drains on its grant"
    );
}

async fn assert_report_granted_without_seat(orch: &Orchestrator) {
    let unseated = orch
        .db
        .local
        .query_opt_i64(
            "SELECT seat_place = 0 AND parked_at IS NULL AND paced_grant IS NOT NULL
               FROM run_queue WHERE execution_id = 'report'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(unseated, Some(1), "the listed report needs its grant");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_paced_delivery_is_refused_when_its_reading_ages_or_pacing_stops() {
    for stop_pacing in [false, true] {
        let (orch, account) = paced_fixture(10.0).await;
        cairn_core::execution::queue::read(&orch).await.unwrap();
        if stop_pacing {
            set_queue_caps(&orch, None, Some(0));
        } else {
            measure(&orch, &account, 10.0, SAMPLE_MAX_AGE_SECS + 60);
        }
        assert_report_granted_without_seat(&orch).await;
        let refusal = cairn_core::execution::queue::paced_delivery_fence(
            &orch,
            "report",
            "j-report",
            Some("t-report"),
            Some(&account),
        )
        .await
        .unwrap_err();
        if stop_pacing {
            assert_eq!(
                refusal,
                "Queued: not paced, the paced bound no longer admits it"
            );
        } else {
            assert!(
                refusal.starts_with("Queued: not paced, the account's usage reading is ")
                    && refusal.ends_with(" minutes old"),
                "{refusal}"
            );
        }
        assert_eq!(grant_of(&orch, "report").await, None);
        assert_eq!(stamp_of(&orch, "t-report").await, None);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settlement_revokes_a_stale_grant_before_the_delivery_fence() {
    let (orch, account) = paced_fixture(10.0).await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    measure(&orch, &account, 10.0, SAMPLE_MAX_AGE_SECS + 60);
    assert_report_granted_without_seat(&orch).await;

    let state = cairn_core::execution::queue::settle(&orch).await.unwrap();
    let report = state.item("report").unwrap();
    assert!(!report.runs && !report.paced && !report.parked);
    assert_eq!(grant_of(&orch, "report").await, None);
    assert_eq!(
        cairn_core::execution::queue::paced_delivery_fence(
            &orch,
            "report",
            "j-report",
            Some("t-report"),
            Some(&account),
        )
        .await,
        Ok(Admitted::Unseated)
    );
    assert_eq!(stamp_of(&orch, "t-report").await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_account_on_pace_leaves_the_report_queued() {
    let (orch, _) = paced_fixture(60.0).await;
    let state = cairn_core::execution::queue::read(&orch).await.unwrap();
    let report = state.item("report").unwrap();
    assert!(!report.paced && !report.runs);
    assert_eq!(state.held_label("report").as_deref(), Some("Queued 1"));
    assert_eq!(grant_of(&orch, "report").await, None);
}

async fn file_task(orch: &Orchestrator, job: &str, filed_by: &str) {
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO jobs(id,execution_id,project_id,status,parent_job_id,created_at,updated_at)
               VALUES('{job}','report','p','pending','j-report',2,2);
             INSERT INTO delegated_packets(execution_id,id,seq,parent_job_id,parent_turn_id,result_artifact_job_id,status,spec,created_at)
               VALUES('report','pk-{job}',(SELECT COUNT(*) FROM delegated_packets),'j-report','{filed_by}','{job}','materialized','{{}}',2);"
        ))
        .await
        .unwrap();
}

async fn stamp_of(orch: &Orchestrator, turn: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT paced_grant_id FROM turns WHERE id = ?1",
            (turn.to_string(),),
        )
        .await
        .unwrap()
}

async fn fence_task(orch: &Orchestrator, job: &str, account: &str) -> Result<Admitted, String> {
    cairn_core::execution::queue::paced_delivery_fence(orch, "report", job, None, Some(account))
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_starts_only_on_the_grant_its_parent_ran_on() {
    let (orch, account) = paced_fixture(10.0).await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    orch.db
        .local
        .execute_script(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-ordinary','s-report','r-report','j-report',0,'complete','initial',0,0);",
        )
        .await
        .unwrap();
    file_task(&orch, "j-ordinary-child", "t-ordinary").await;

    let admitted = cairn_core::execution::queue::paced_delivery_fence(
        &orch,
        "report",
        "j-report",
        Some("t-report"),
        Some(&account),
    )
    .await
    .unwrap();
    assert_eq!(admitted, Admitted::Paced);
    file_task(&orch, "j-child", "t-report").await;
    assert_eq!(
        fence_task(&orch, "j-child", &account).await.unwrap(),
        Admitted::Paced
    );
    assert!(fence_task(&orch, "j-ordinary-child", &account)
        .await
        .is_err());

    assert!(cairn_core::execution::queue::paced_delivery_fence(
        &orch,
        "report",
        "j-report",
        None,
        Some("another")
    )
    .await
    .is_err());
    let db = orch.db.local.clone();
    db.execute_script(
        "UPDATE run_queue SET paced_note = NULL, paced_note_at = NULL;
         DELETE FROM paced_account_drains;",
    )
    .await
    .unwrap();
    measure(&orch, &account, 10.0, 0);
    cairn_core::execution::queue::read(&orch).await.unwrap();
    let replaced = grant_of(&orch, "report").await.expect("granted afresh");
    assert!(!replaced.id.is_empty());
    assert!(fence_task(&orch, "j-child", &account).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuation_is_paced_only_on_a_live_grant_and_held_without_one() {
    let (orch, _) = paced_fixture(10.0).await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    assert!(fence_continuation(&orch, "j-report").await.unwrap());
    assert!(
        !fence_continuation(&orch, "j-busy").await.unwrap(),
        "seated"
    );
    orch.db
        .local
        .execute(
            "UPDATE run_queue SET paced_grant = NULL WHERE execution_id = 'report'",
            (),
        )
        .await
        .unwrap();
    let held = fence_continuation(&orch, "j-report").await.unwrap_err();
    assert!(held.starts_with("Queued"), "{held}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_requeued_turn_records_the_grant_it_is_finally_delivered_on() {
    let (orch, account) = paced_fixture(10.0).await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-next','s-report','r-report','j-report',2,'pending','follow_up',2,2);",
    )
    .await
    .unwrap();
    let fence = |account: String| {
        let orch = orch.clone();
        async move {
            cairn_core::execution::queue::paced_delivery_fence(
                &orch,
                "report",
                "j-report",
                Some("t-next"),
                Some(&account),
            )
            .await
        }
    };
    fence(account.clone()).await.unwrap();
    let first = grant_of(&orch, "report").await.unwrap().id;
    assert_eq!(
        stamp_of(&orch, "t-next").await.as_deref(),
        Some(first.as_str())
    );

    assert!(fence("another".into()).await.is_err());
    db.execute_script(
        "UPDATE run_queue SET paced_note = NULL, paced_note_at = NULL;
         DELETE FROM paced_account_drains;",
    )
    .await
    .unwrap();
    measure(&orch, &account, 10.0, 0);
    cairn_core::execution::queue::read(&orch).await.unwrap();
    let second = grant_of(&orch, "report").await.unwrap().id;
    assert_ne!(first, second);
    fence(account.clone()).await.unwrap();
    assert_eq!(
        stamp_of(&orch, "t-next").await.as_deref(),
        Some(second.as_str()),
        "the final claim records the grant it delivers on"
    );

    db.execute(
        "UPDATE run_queue SET paced_grant = NULL, seat_place = 1",
        (),
    )
    .await
    .unwrap();
    fence(account).await.unwrap();
    assert_eq!(stamp_of(&orch, "t-next").await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_runs_only_while_the_paced_admission_stands() {
    let (orch, account) = paced_fixture(10.0).await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    let claim = |orch: Orchestrator, account: String| {
        tokio::task::spawn_blocking(move || {
            let claimed = std::sync::atomic::AtomicBool::new(false);
            let answer = cairn_core::execution::queue::claim_under_queue(
                &orch,
                "report",
                "j-report",
                "t-report",
                Some(&account),
                || {
                    claimed.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
            )
            .unwrap();
            (answer.is_some(), claimed.into_inner())
        })
    };
    assert_eq!(
        claim(orch.clone(), account.clone()).await.unwrap(),
        (true, true),
        "admitted: the claim runs"
    );
    orch.db
        .local
        .execute(
            "UPDATE run_queue SET parked_at = 1 WHERE execution_id = 'report'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        claim(orch.clone(), account.clone()).await.unwrap(),
        (false, false),
        "a park before the claim leaves it unclaimed"
    );
    orch.db
        .local
        .execute(
            "UPDATE run_queue SET parked_at = NULL, paced_grant = NULL WHERE execution_id = 'report'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        claim(orch, account).await.unwrap(),
        (false, false),
        "a revocation before the claim leaves it unclaimed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reseated_grant_counts_until_its_turns_drain() {
    let (orch, account) = paced_fixture(10.0).await;
    let db = orch.db.local.clone();
    cairn_core::execution::queue::read(&orch).await.unwrap();
    db.execute_script(
        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-live','s-report','r-report','j-report',2,'pending','follow_up',2,2);",
    )
    .await
    .unwrap();
    let admitted = cairn_core::execution::queue::paced_delivery_fence(
        &orch,
        "report",
        "j-report",
        Some("t-live"),
        Some(&account),
    )
    .await
    .unwrap();
    assert_eq!(admitted, Admitted::Paced);
    db.execute_script(format!(
        "UPDATE turns SET state = 'running' WHERE id = 't-live';
         UPDATE jobs SET current_turn_id = 't-live', status = 'running' WHERE id = 'j-report';
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('i-report2','p',3,'I','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
           SELECT 'report2','recipe-default','i-report2','p','running',3,1,snapshot FROM executions WHERE id='report';
         INSERT INTO jobs(id,execution_id,project_id,status,recipe_node_id,created_at,updated_at)
           SELECT 'j-report2','report2','p','pending',recipe_node_id,1,1 FROM jobs WHERE id='j-report';
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,account_id,created_at,updated_at)
           VALUES('s-report2','j-report2','claude','native-report2','open',1,'{account}',1,1);
         INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
           VALUES('r-report2','j-report2','s-report2','live',1,1);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-report2','s-report2','r-report2','j-report2',1,'complete','initial',1,1);
         UPDATE jobs SET current_turn_id='t-report2', current_session_id='s-report2' WHERE id='j-report2';
         INSERT INTO provider_limit_holds(id,job_id,turn_id,backend,boundary_source,kind,created_at,updated_at)
           VALUES('h-report2','j-report2','t-report2','claude','queue','launch',1,1);"
    ))
    .await
    .unwrap();
    cairn_core::execution::queue::testing::seed_stored_status(&db).await;
    db.execute(
        "UPDATE run_queue SET parked_at = 1 WHERE execution_id = 'busy'",
        (),
    )
    .await
    .unwrap();
    let state = cairn_core::execution::queue::read(&orch).await.unwrap();
    assert!(state.runs("report"), "{state:?}");
    let report = state.item("report").unwrap();
    assert!(!report.paced, "seated work is not paced");
    assert!(
        grant_of(&orch, "report").await.is_some(),
        "the grant counts while its turn runs"
    );
    measure(&orch, &account, 10.0, 0);
    cairn_core::execution::queue::read(&orch).await.unwrap();
    assert_eq!(grant_of(&orch, "report2").await, None, "account occupied");

    db.execute_script(
        "UPDATE turns SET state = 'complete' WHERE id = 't-live';
         UPDATE run_queue SET paced_note = NULL, paced_note_at = NULL;",
    )
    .await
    .unwrap();
    cairn_core::execution::queue::read(&orch).await.unwrap();
    assert_eq!(grant_of(&orch, "report").await, None, "drained");
    db.execute(
        "UPDATE run_queue SET paced_note = NULL, paced_note_at = NULL",
        (),
    )
    .await
    .unwrap();
    cairn_core::execution::queue::read(&orch).await.unwrap();
    assert_eq!(
        grant_of(&orch, "report2").await,
        None,
        "a reading no newer than the drain"
    );

    db.execute_script(
        "UPDATE paced_account_drains SET drained_at = drained_at - 100;
         UPDATE run_queue SET paced_note = NULL, paced_note_at = NULL;",
    )
    .await
    .unwrap();
    cairn_core::execution::queue::read(&orch).await.unwrap();
    assert!(grant_of(&orch, "report2").await.is_some());
}

async fn note_of(orch: &Orchestrator, execution: &str) -> (Option<String>, Option<i64>) {
    orch.db
        .local
        .query_opt(
            "SELECT paced_note, paced_note_at FROM run_queue WHERE execution_id = ?1",
            (execution.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
        .unwrap_or_default()
}

async fn report_on(orch: &Orchestrator, backend: &str) {
    let selection = serde_json::json!({ "chosen": { "backend": backend, "model": "m" } });
    orch.db
        .local
        .execute_script(format!(
            "UPDATE sessions SET backend = '{backend}', account_id = NULL WHERE id = 's-report';
             UPDATE jobs SET selection = '{selection}' WHERE id = 'j-report';"
        ))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn work_on_a_backend_without_a_subscription_is_never_paced() {
    let backend = "openrouter";
    let (orch, _) = paced_fixture(10.0).await;
    report_on(&orch, backend).await;
    let state = cairn_core::execution::queue::read(&orch).await.unwrap();
    let report = state.item("report").unwrap();
    assert!(!report.paced && !report.runs, "{backend}: {state:?}");
    assert_eq!(state.held_label("report").as_deref(), Some("Queued 1"));
    assert_eq!(grant_of(&orch, "report").await, None, "{backend}");
    let (note, _) = note_of(&orch, "report").await;
    assert_eq!(
        note.as_deref(),
        Some(
            format!("the work runs on {backend}, which has no subscription account to pace")
                .as_str()
        )
    );

    orch.db
        .local
        .execute(
            "UPDATE run_queue SET paced_note_at = paced_note_at - 60 WHERE execution_id = 'report'",
            (),
        )
        .await
        .unwrap();
    let (_, noted_at) = note_of(&orch, "report").await;
    cairn_core::execution::queue::read(&orch).await.unwrap();
    assert_eq!(note_of(&orch, "report").await.1, noted_at, "{backend}");

    assert_eq!(
        cairn_core::execution::queue::paced_delivery_fence(
            &orch,
            "report",
            "j-report",
            Some("t-report"),
            None,
        )
        .await,
        Ok(Admitted::Unseated),
        "{backend}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_start_is_paced_on_the_backend_its_launch_would_choose() {
    let (orch, _) = paced_fixture(10.0).await;
    let db = orch.db.local.clone();
    db.execute_script(
        "UPDATE jobs SET current_session_id = NULL, agent_config_id = 'reporter',
           model = 'openai/gpt-5' WHERE id = 'j-report';",
    )
    .await
    .unwrap();
    cairn_core::execution::queue::read(&orch).await.unwrap();
    assert_eq!(grant_of(&orch, "report").await, None);
    assert_eq!(
        note_of(&orch, "report").await.0.as_deref(),
        Some("the work runs on openrouter, which has no subscription account to pace")
    );

    db.execute_script(
        "UPDATE jobs SET model = 'sonnet' WHERE id = 'j-report';
         UPDATE run_queue SET paced_note = NULL, paced_note_at = NULL;",
    )
    .await
    .unwrap();
    cairn_core::execution::queue::read(&orch).await.unwrap();
    let grant = grant_of(&orch, "report")
        .await
        .expect("Claude work is granted");
    assert_eq!(grant.account_id, None, "unbound until its launch pins one");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_unbound_grant_for_unsubscribed_work_is_revoked() {
    let backend = "openrouter";
    for cold in [false, true] {
        let (orch, _) = paced_fixture(10.0).await;
        cairn_core::execution::queue::read(&orch).await.unwrap();
        if cold {
            orch.db
                .local
                .execute_script(
                    "UPDATE jobs SET current_session_id = NULL, agent_config_id = 'reporter',
                       model = 'openai/gpt-5' WHERE id = 'j-report';",
                )
                .await
                .unwrap();
        } else {
            report_on(&orch, backend).await;
        }
        revokes_a_stored_unbound_grant(&orch, backend).await;
    }
}

async fn revokes_a_stored_unbound_grant(orch: &Orchestrator, backend: &str) {
    let unbound = Grant {
        id: "g-old".into(),
        granted_at: orch.services.clock.now(),
        account_id: None,
        sample_at: None,
        resets_at: None,
    };
    orch.db
        .local
        .execute(
            "UPDATE run_queue SET paced_grant = ?1 WHERE execution_id = 'report'",
            (serde_json::to_string(&unbound).unwrap(),),
        )
        .await
        .unwrap();
    let state = cairn_core::execution::queue::read(orch).await.unwrap();
    assert!(!state.item("report").unwrap().paced, "{backend}");
    assert_eq!(grant_of(orch, "report").await, None, "{backend}");
    assert_eq!(
        note_of(orch, "report").await.0,
        Some(format!(
            "the work runs on {backend}, which has no subscription account to pace"
        ))
    );
}
