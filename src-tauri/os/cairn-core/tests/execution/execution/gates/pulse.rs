use std::time::Duration;

use crate::execution::gates::env;
use cairn_core::execution::gates::pulse::testing::{mark_installed, pass, run_gate_sweep_loop};
use cairn_core::execution::gates::pulse::{
    pass_line, PassSummary, StallEvent, StallMonitor, StallReadings, SweepLoopConfig, SweepPulse,
    Trigger,
};
use cairn_core::execution::gates::sweep::testing::{execution, file, resolve_issue, Env};
use cairn_core::execution::gates::sweep::SweepReport;
use cairn_core::internal::execution_testing::confirm_artifact;
use serde_json::json;
use tokio::sync::mpsc;

fn readings(progress_at: Option<i64>) -> StallReadings {
    StallReadings {
        progress_at,
        last_pass_ms: 7,
    }
}

fn merged_after(number: i32) -> serde_json::Value {
    json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": "merged"}])
}

fn start_loop(env: &Env, config: SweepLoopConfig) -> mpsc::UnboundedSender<()> {
    let (tx, rx) = mpsc::unbounded_channel();
    cairn_common::task::spawn(run_gate_sweep_loop(env.orch.clone(), rx, config));
    tx
}

async fn passes(env: &Env, passes: u64) -> PassSummary {
    let mut rx = env.orch.sweep_pulse.subscribe();
    let summary = tokio::time::timeout(
        Duration::from_secs(5),
        rx.wait_for(|summary| summary.passes_completed >= passes),
    )
    .await
    .unwrap_or_else(|_| panic!("no pass {passes} within 5s"))
    .unwrap()
    .clone();
    summary
}

#[test]
fn the_monitor_reports_onset_repeat_and_recovery_once_each() {
    let mut monitor = StallMonitor::default();
    let progress = Some(1_000);
    assert_eq!(monitor.observe(1_000 + 299, &readings(progress)), None);
    assert_eq!(monitor.observe(1_000 + 300, &readings(progress)), None);
    assert_eq!(
        monitor.observe(1_000 + 360, &readings(progress)),
        Some(StallEvent::Onset { since: 1_000 })
    );
    assert_eq!(monitor.observe(1_000 + 361, &readings(progress)), None);
    assert_eq!(
        monitor.observe(1_000 + 360 + 299, &readings(progress)),
        None
    );
    assert_eq!(
        monitor.observe(1_000 + 360 + 300, &readings(progress)),
        Some(StallEvent::Repeat { since: 1_000 })
    );
    assert_eq!(
        monitor.observe(1_000 + 360 + 301, &readings(progress)),
        None
    );
    assert_eq!(
        monitor.observe(1_000 + 700, &readings(Some(1_000 + 699))),
        Some(StallEvent::Recovered { lasted_s: 700 })
    );
    assert_eq!(
        monitor.observe(1_000 + 701, &readings(Some(1_000 + 699))),
        None
    );
    let mut idle = StallMonitor::default();
    assert_eq!(idle.observe(1_000_000, &readings(None)), None);
}

#[test]
fn the_pass_line_carries_every_count_and_the_clause_tally() {
    let mut report = SweepReport {
        released: vec!["a".to_string()],
        foreclosed: vec!["g".to_string()],
        evaluated: 5,
        candidates: 2,
        ..SweepReport::default()
    };
    report
        .clauses
        .insert(("issue_resolution".to_string(), "no_evidence"), 3);
    report
        .clauses
        .insert(("issue_resolution".to_string(), "satisfied"), 1);
    report
        .clauses
        .insert(("pr_state".to_string(), "foreclosed"), 1);
    assert_eq!(
        pass_line(Trigger::Nudge, &report, Duration::from_millis(12)),
        "execution gate sweep pass trigger=nudge duration_ms=12 evaluated=5 candidates=2 \
         released=1 foreclosed=1 \
         clauses=issue_resolution:no_evidence=3,satisfied=1;pr_state:foreclosed=1 \
         settle_wait_ms=0 settle_lock_ms=0 facts_ms=0 act_ms=0 act_records=0 act_resumes=0 \
         act_resume_ms=0 act_displacements=0"
    );
    let timed = SweepReport {
        queue: cairn_core::execution::queue::SettleTimings {
            wait_ms: 1,
            lock_ms: 9,
            facts_ms: 8,
            act_ms: 30,
            act_records: 2,
            act_resumes: 3,
            act_resume_ms: 25,
            act_displacements: 1,
        },
        ..SweepReport::default()
    };
    assert_eq!(
        pass_line(Trigger::Tick, &timed, Duration::ZERO),
        "execution gate sweep pass trigger=tick duration_ms=0 evaluated=0 candidates=0 \
         released=0 foreclosed=0 clauses=- settle_wait_ms=1 settle_lock_ms=9 facts_ms=8 \
         act_ms=30 act_records=2 act_resumes=3 act_resume_ms=25 act_displacements=1"
    );
}

#[tokio::test]
async fn a_merge_while_holds_are_pending_releases_them_within_one_pass() {
    let env = env("pulse-merge.db").await;
    file(&env, 2, merged_after(1)).await.unwrap();
    file(&env, 3, merged_after(1)).await.unwrap();
    assert_eq!(execution(&env, 2).await.1, "held");
    assert_eq!(execution(&env, 3).await.1, "held");

    let nudge = start_loop(&env, SweepLoopConfig::default());
    let boot = passes(&env, 1).await;
    assert_eq!(boot.trigger, Some(Trigger::Boot));

    cairn_core::issues::status::update_status(
        &env.orch,
        "i1",
        "merged",
        cairn_core::issues::status::ResolutionActor::Agent,
    )
    .await
    .unwrap();
    nudge.send(()).unwrap();
    let after = passes(&env, 2).await;
    assert_eq!(after.trigger, Some(Trigger::Nudge), "{}", after.line);
    assert_eq!(execution(&env, 2).await.1, "running");
    assert_eq!(execution(&env, 3).await.1, "running");
}

async fn report_awaiting_confirmation(env: &Env, number: i32) -> String {
    use cairn_core::models::{
        ExecutionSnapshot, RecipeFile, RecipeSnapshot, TriggerContext, TriggerType,
    };
    let recipe =
        RecipeFile::from_yaml(cairn_core::execution::report_resolution::REPORT_RECIPE_YAML)
            .unwrap()
            .into_recipe(None, Some("p".to_string()));
    let snapshot = ExecutionSnapshot::new(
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
            issue_id: Some(format!("i{number}")),
            project_id: "p".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    let [(node_id, report_name)] = <[_; 1]>::try_from(
        cairn_core::execution::report_resolution::report_terminals(&snapshot),
    )
    .unwrap();
    let (execution_id, job_id) = (format!("report-{number}"), format!("reporter-{number}"));
    env.db
        .execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
               VALUES(?1, 'report', ?2, 'p', 'running', 1, 1, ?3, 'canonical')",
            (
                execution_id.clone(),
                format!("i{number}"),
                snapshot.to_json().unwrap(),
            ),
        )
        .await
        .unwrap();
    env.db
        .execute(
            "INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, recipe_node_id, status, uri_segment, created_at, updated_at)
               VALUES(?1, ?2, 'p', ?3, 'Reporter', ?4, 'complete', 'reporter', 1, 1)",
            (job_id.clone(), execution_id, format!("i{number}"), node_id),
        )
        .await
        .unwrap();
    env.db
        .execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES(?1, ?2, ?3, '{\"result\":\"measured\"}', 1, ?3, 0, 1, 1)",
            (format!("report-artifact-{number}"), job_id.clone(), report_name),
        )
        .await
        .unwrap();
    job_id
}

#[tokio::test]
async fn a_confirmed_report_releases_its_waiter_without_holding_the_sweep_through_its_resolution() {
    let env = env("pulse-report-done.db").await;
    let reporter = report_awaiting_confirmation(&env, 1).await;
    let done_after_1 =
        json!([{"fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "done"}]);
    file(&env, 2, done_after_1).await.unwrap();
    file(&env, 3, merged_after(4)).await.unwrap();
    assert_eq!(execution(&env, 2).await.1, "held");
    assert_eq!(execution(&env, 3).await.1, "held");

    confirm_artifact(&env.orch, &env.db, &reporter)
        .await
        .unwrap();
    env.db
        .execute(
            "UPDATE executions SET status = 'complete' WHERE id = 'report-1'",
            (),
        )
        .await
        .unwrap();

    let in_flight = cairn_core::issues::crud::lock_resolution(&env.db, "i1").await;
    resolve_issue(&env, 4, "merged").await;
    tokio::time::timeout(Duration::from_secs(5), pass(&env.orch, Trigger::Tick))
        .await
        .expect("a sweep pass never waits on an issue's resolution cascade");
    assert_eq!(
        execution(&env, 3).await.1,
        "running",
        "another issue's gate releases while 1 is still resolving"
    );
    assert_eq!(execution(&env, 2).await.1, "held", "1 is not done yet");

    let confirmed_at = env
        .db
        .query_opt_i64(
            "SELECT report_resolution_at FROM executions WHERE id = 'report-1'",
            (),
        )
        .await
        .unwrap()
        .expect("the confirmation recorded its intent");
    drop(in_flight);
    tokio::time::timeout(Duration::from_secs(5), async {
        while env
            .db
            .query_opt_text("SELECT status FROM issues WHERE id = 'i1'", ())
            .await
            .unwrap()
            .as_deref()
            != Some("done")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the confirmed report resolves its issue done");
    let settled = cairn_core::issues::resolution_tests::settled_event(
        &env.orch,
        "i1",
        Duration::from_secs(5),
    )
    .await
    .expect("the settlement records its event");
    assert_eq!(settled["requested_at_ms"], confirmed_at * 1000);
    pass(&env.orch, Trigger::Nudge).await;
    assert_eq!(
        execution(&env, 2).await.1,
        "running",
        "the next pass after the resolution releases its waiter"
    );
}

#[test]
fn a_loop_with_no_completed_pass_counts_from_its_start() {
    let pulse = SweepPulse::new();
    assert_eq!(pulse.stalled_since(10_000), None);
    mark_installed(&pulse, 1_000);
    assert_eq!(pulse.stalled_since(1_300), None);
    assert_eq!(pulse.stalled_since(1_301), Some(1_000));
}
