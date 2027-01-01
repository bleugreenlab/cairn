use cairn_core::execution::review_verdicts::{BRANCH_REGENERATIONS_SQL, REPLAY_PREDECESSOR_SQL};
use cairn_core::internal::orchestrator::attention_push::{
    latest_push_fingerprint, list_pending, stamp_delivered, Push, Wake,
};
use cairn_core::internal::orchestrator::lifecycle::create_review_push_for_pr_open;
use cairn_core::internal::orchestrator::lifecycle::review_push::{
    bounded_rearm_candidates, parked_gate_ref_sql, rearm_candidate_jobs_sql,
    rearm_one_bounded_failed_review, record_bounded_rearm_lookup_failure,
    resolve_producing_job_sql, review_artifact_ref_sql, spawn_turn_end_checks,
    BOUNDED_REARM_CANDIDATES_SQL, DORMANT_INFRA_RETRY_COOLDOWN_SECONDS,
};
use cairn_core::internal::orchestrator::lifecycle::review_push_testing::*;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::Value;
use std::sync::Arc;

#[tokio::test]
async fn later_requester_that_wins_single_flight_becomes_the_durable_current_owner() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);

    let first = cairn_core::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
        .expect("persist first requester");
    let winner = cairn_core::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
        .expect("persist concurrent requester");

    cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
        &orch, "j-prod", &winner, "claimed", None,
    )
    .expect("the later requester wins single-flight");
    cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
        &orch,
        "j-prod",
        &first,
        "superseded",
        Some("another turn-end check attempt won the slot"),
    )
    .expect("terminalize the losing requester");

    let current =
        cairn_core::execution::checks_turn_end::current_turn_end_attempt(&orch.db.local, "j-prod")
            .await
            .unwrap()
            .unwrap();
    assert_eq!(current.id, winner);
    assert_eq!(current.state, "claimed");
}

fn waited_on_lanes(
    lanes: &[(&str, cairn_checks::status::lane::NodeCheckState, &str)],
) -> cairn_checks::status::settlement::ChecksSnapshot {
    let statuses: Vec<_> = lanes
        .iter()
        .map(|(name, state, when)| {
            let mut status =
                cairn_checks::status::lane::test_status(name, "advisory", when, *state);
            status.job_id = "j-prod".to_string();
            status
        })
        .collect();
    let settlement = cairn_checks::status::settlement::classify(
        &statuses,
        cairn_checks::status::settlement::HeadTurn::Idle,
        false,
    );
    cairn_checks::status::settlement::ChecksSnapshot {
        statuses,
        settlement,
        terminal_reason: None,
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    }
}

#[tokio::test]
async fn waiting_on_a_dormant_pr_owners_verdictless_review_lanes_arms_its_wave() {
    use cairn_checks::status::lane::NodeCheckState;
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);

    let snapshot = waited_on_lanes(&[
        ("rust-tests", NodeCheckState::Passed, "review"),
        ("rust-lint", NodeCheckState::Pending, "review"),
    ]);
    assert!(
        cairn_core::execution::checks_settlement::arm_wave_for_waiter(&orch, "j-prod", &snapshot)
    );
    assert!(
        wave_scheduled(&orch, "j-prod"),
        "the waiter's arrival arms the dormant owner's wave"
    );
}

#[tokio::test]
async fn waiting_on_a_verdictless_write_lane_arms_nothing() {
    use cairn_checks::status::lane::NodeCheckState;
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);

    let snapshot = waited_on_lanes(&[
        ("rust-tests", NodeCheckState::Passed, "review"),
        ("rust-fmt", NodeCheckState::Pending, "write"),
    ]);
    assert!(
        !cairn_core::execution::checks_settlement::arm_wave_for_waiter(&orch, "j-prod", &snapshot)
    );
    assert!(!wave_scheduled(&orch, "j-prod"));
}

#[tokio::test]
async fn bounded_rearm_lookup_failure_becomes_visible_infrastructure_evidence() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_failed_check(&db, "capacity", 1).await;
    let orch = test_orchestrator(db);

    record_bounded_rearm_lookup_failure(&orch, "j-prod", "object database unavailable")
        .await
        .unwrap();

    let row = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT failure_kind, output_tail, infra_failure_streak
                           FROM check_result_cache WHERE job_id='j-prod'",
                        (),
                    )
                    .await?;
                let row = rows.next().await?.expect("check result");
                Ok::<_, cairn_core_base::storage::DbError>((
                    row.text(0)?,
                    row.text(1)?,
                    row.i64(2)?,
                ))
            })
        })
        .await
        .unwrap();
    assert_eq!(row.0, "infrastructure");
    assert!(row.1.contains("object database unavailable"), "{}", row.1);
    assert_eq!(row.2, 2);
}

#[tokio::test]
async fn bounded_rearm_lookup_failure_leaves_a_recorded_verdict_alone() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_failed_check(&db, "capacity", 1).await;
    db.execute_script(
        "INSERT INTO check_result_observations
           (id, project_id, commit_sha, tree_hash, check_name, input_hash,
            environment_fingerprint, exit_code, verdict, complete, reusable,
            parser_version, result_schema_version, ran_at, duration_ms, job_id,
            cadence, output_tail)
         VALUES('obs-1','p-rev','commit','tree','typecheck','input-tc','env-a',0,'passed',1,1,
                1,1,1,5,'j-prod','review','ok');
         INSERT INTO check_result_cache
           (project_id, tree_hash, input_hash, check_name, environment_fingerprint,
            result_schema_version, source_observation_id, exit_code, passed,
            output_tail, duration_ms, ran_at, job_id, failure_kind, infra_failure_streak)
         VALUES('p-rev','tree','input-tc','typecheck','env-a',1,'obs-1',0,1,'ok',5,1,'j-prod',NULL,0);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    record_bounded_rearm_lookup_failure(&orch, "j-prod", "object database unavailable")
        .await
        .unwrap();

    let rows = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT check_name, passed, COALESCE(failure_kind,''), infra_failure_streak
                           FROM check_result_cache WHERE job_id='j-prod'
                          ORDER BY check_name",
                        (),
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((row.text(0)?, row.i64(1)?, row.text(2)?, row.i64(3)?));
                }
                Ok::<_, cairn_core_base::storage::DbError>(out)
            })
        })
        .await
        .unwrap();

    assert_eq!(
        rows,
        vec![
            ("review".to_string(), 0, "infrastructure".to_string(), 2),
            ("typecheck".to_string(), 1, String::new(), 0),
        ],
        "the infra row takes the failure and the streak; the recorded verdict is untouched"
    );
}

#[tokio::test]
async fn bounded_rearm_selects_retryable_review_work() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 1).await;
    insert_failed_check(&db, "infrastructure", 0).await;

    let orch = test_orchestrator(db);
    assert_eq!(
        bounded_rearm_candidates(&orch.db).await.unwrap()[0].job_id,
        "j-prod",
        "transient infrastructure failures are eligible below the retry bound"
    );

    orch.db
        .local
        .execute("UPDATE jobs SET status='running' WHERE id='j-prod'", ())
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE check_result_cache SET infra_failure_streak=?1, ran_at=(unixepoch()-600)*1000",
            (cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,),
        )
        .await
        .unwrap();
    assert_eq!(
        bounded_rearm_candidates(&orch.db).await.unwrap()[0].job_id,
        "j-prod",
        "a dormant open-PR owner is retried after the bounded cooldown even while its job remains running"
    );

    orch.db
        .local
        .execute("UPDATE turns SET state='running' WHERE id='t-prod'", ())
        .await
        .unwrap();
    assert!(
        bounded_rearm_candidates(&orch.db).await.unwrap().is_empty(),
        "a live agent turn must never be mistaken for dormant review work"
    );
    orch.db
        .local
        .execute("UPDATE turns SET state='complete' WHERE id='t-prod'", ())
        .await
        .unwrap();
    assert!(
        !rearm_one_bounded_failed_review(&orch).await,
        "a cooled candidate is asked, and nothing about its lane has changed"
    );
    let streak: i64 = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT infra_failure_streak FROM check_result_cache WHERE job_id='j-prod'",
                        (),
                    )
                    .await?;
                rows.next().await?.expect("check result").i64(0)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        streak,
        cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,
        "cooling is not a fact: no counter is released without one (cairn/5357)"
    );

    orch.db
        .local
        .execute(
            "UPDATE check_result_cache SET infra_failure_streak=?1, ran_at=unixepoch()*1000",
            (cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,),
        )
        .await
        .unwrap();
    assert!(
        bounded_rearm_candidates(&orch.db).await.unwrap().is_empty(),
        "the attempt bound remains a hot-loop circuit breaker during the cooldown"
    );
}

#[tokio::test]
async fn bounded_rearm_candidates_never_walk_the_check_history() {
    let db = test_db().await;
    let plan = query_plan(
        &db,
        BOUNDED_REARM_CANDIDATES_SQL,
        vec![Value::Integer(DORMANT_INFRA_RETRY_COOLDOWN_SECONDS)],
    )
    .await;

    assert!(
        !plan.contains("SCAN check_result_cache"),
        "the sweep reaches the cache one live job at a time; a plan that scans \
         it is the history walk coming back:\n{plan}"
    );
    assert!(
        plan.contains("SEARCH c USING INDEX idx_check_result_cache_job"),
        "the driving set is `live_job`, and each of its jobs seeks its own cache \
         rows through idx_check_result_cache_job (migration 0093):\n{plan}"
    );
    let cache_reads = plan
        .lines()
        .filter(|step| step.contains("check_result_cache"))
        .count();
    assert_eq!(
        cache_reads, 1,
        "the cache is read exactly ONCE and ranked; a second access is the \
         newest-row anti-join coming back, which pays for a job's whole history \
         once per row of it:\n{plan}"
    );
    assert!(
        plan.contains("SEARCH j USING INDEX idx_jobs_issue_id"),
        "`live_job` is driven by the unresolved ISSUES and reaches their jobs by \
         index; driving it from `jobs` walks every job ever run:\n{plan}"
    );
}

#[tokio::test]
async fn superseded_history_on_a_live_job_yields_only_its_newest_rows() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 1).await;

    let mut script = String::new();
    for generation in 1..=100 {
        for check in 0..4 {
            let ran_at = generation * 1000 + check;
            script.push_str(&format!(
                "INSERT INTO check_result_cache
                   (project_id, tree_hash, input_hash, check_name, exit_code, passed,
                    output_tail, duration_ms, ran_at, job_id, failure_kind,
                    infra_failure_streak)
                 VALUES('p-rev','tree','h{ran_at}','c{check}',-1,0,'failed',0,{ran_at},
                        'j-prod','infrastructure',0);"
            ));
        }
    }
    db.execute_script(&script).await.unwrap();
    let orch = test_orchestrator(db);

    let candidates = bounded_rearm_candidates(&orch.db).await.unwrap();
    let ran_at: Vec<i64> = candidates.iter().map(|row| row.ran_at).collect();
    assert_eq!(
        ran_at,
        vec![100_000, 100_001, 100_002, 100_003],
        "one candidate per check name -- its newest row -- and nothing from the \
         superseded generations behind them"
    );
}

const REARM_ARM_MUTATIONS: [(&str, &str, &str); 3] = [
    (
        "UPDATE issues SET status='merged' WHERE id='i-rev'",
        "UPDATE issues SET status='active' WHERE id='i-rev'",
        "a resolved issue is not live work, and live work is the driving set",
    ),
    (
        "UPDATE check_result_cache SET failure_kind='timed_out'",
        "UPDATE check_result_cache SET failure_kind='infrastructure'",
        "only capacity and infrastructure failures are substrate faults",
    ),
    (
        "UPDATE artifacts SET artifact_type='plan'",
        "UPDATE artifacts SET artifact_type='create-pr'",
        "without a create-pr artifact or an open PR there is no review to re-arm",
    ),
];

#[tokio::test]
async fn bounded_rearm_candidate_arms_survive_the_live_job_drive() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 1).await;
    insert_failed_check(&db, "infrastructure", 0).await;
    let orch = test_orchestrator(db);

    let baseline = bounded_rearm_candidates(&orch.db).await.unwrap();
    assert_eq!(
        baseline.first().map(|candidate| candidate.job_id.as_str()),
        Some("j-prod"),
        "the seeded job satisfies every arm of the candidate statement"
    );

    for (suppress, restore, why) in REARM_ARM_MUTATIONS {
        orch.db.local.execute(suppress, ()).await.unwrap();
        let suppressed = bounded_rearm_candidates(&orch.db).await.unwrap();
        assert!(suppressed.is_empty(), "{why}");
        orch.db.local.execute(restore, ()).await.unwrap();
    }

    let restored = bounded_rearm_candidates(&orch.db).await.unwrap();
    assert_eq!(
        restored.first().map(|candidate| candidate.job_id.as_str()),
        Some("j-prod"),
        "every arm was restored, so the job is a candidate again"
    );
}

async fn query_plan(db: &LocalDb, sql: &str, binds: Vec<Value>) -> String {
    let sql = format!("EXPLAIN QUERY PLAN {sql}");
    db.read(move |conn| {
        let sql = sql.clone();
        let binds = binds.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, binds).await?;
            let mut plan = String::new();
            while let Some(row) = rows.next().await? {
                plan.push_str(&row.text(3)?);
                plan.push('\n');
            }
            Ok::<_, cairn_core_base::storage::DbError>(plan)
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn the_submission_under_review_lookup_seeks_the_receipt_key() {
    let db = test_db().await;
    let plan = query_plan(
        &db,
        cairn_core::internal::orchestrator::lifecycle::review_push::REVIEW_TOLD_SQL,
        vec![Value::Text(
            "review:cairn://p/cairn/1#submission:s".to_string(),
        )],
    )
    .await;
    assert!(
        plan.contains("SEARCH delivery_receipts USING") && plan.contains("(fact_key=?)"),
        "seeks one receipt key: {plan}"
    );
    assert!(!plan.contains("SCAN"), "never walks every receipt: {plan}");
}

#[tokio::test]
async fn review_readiness_statements_seek_by_job() {
    let db = test_db().await;
    let statements = [
        (
            "resolve_producing_job_for_issue",
            resolve_producing_job_sql(),
            vec![Value::Text("i-rev".to_string())],
            "SEARCH a USING COVERING INDEX idx_artifacts_job_review",
        ),
        (
            "rearm_candidate_jobs",
            rearm_candidate_jobs_sql(),
            Vec::new(),
            "SEARCH a USING COVERING INDEX idx_artifacts_job_review",
        ),
        (
            "review_artifact_ref",
            review_artifact_ref_sql(),
            vec![Value::Text("j-prod".to_string())],
            "SEARCH a USING INDEX idx_artifacts_job_review",
        ),
        (
            "parked_gate_ref",
            parked_gate_ref_sql(),
            vec![Value::Text("j-prod".to_string())],
            "SEARCH a USING INDEX idx_artifacts_job_review",
        ),
    ];
    for (name, sql, binds, outer) in statements {
        let plan = query_plan(&db, &sql, binds).await;
        assert!(
            plan.contains(outer),
            "{name}: a job's artifacts are reached by job, through the index \
             that covers the reviewable predicate (migration 0333):\n{plan}"
        );
        assert!(
            plan.contains("SEARCH newer USING COVERING INDEX idx_artifacts_output_job_version"),
            "{name}: the chain-head test seeks 0306's index and reads no row \
             bodies:\n{plan}"
        );
        assert!(
            !plan.contains("idx_artifacts_type"),
            "{name}: an artifact index keyed by TYPE is keyed by the workspace's \
             history: every plan or create-pr ever written matches it, and \
             intersecting that set per job is the 90-second evaluation coming \
             back:\n{plan}"
        );
    }

    let step = query_plan(
        &db,
        REPLAY_PREDECESSOR_SQL,
        vec![
            Value::Text("p-rev".to_string()),
            Value::Text("b".to_string()),
            Value::Text("head".to_string()),
        ],
    )
    .await;
    assert!(
        step.contains("idx_branch_advance_acceptances_replayed_head") && !step.contains("SCAN a"),
        "a replay-chain step seeks the accepted install by the head it produced:\n{step}"
    );

    let regenerations = query_plan(
        &db,
        BRANCH_REGENERATIONS_SQL,
        vec![
            Value::Text("p-rev".to_string()),
            Value::Text("b".to_string()),
        ],
    )
    .await;
    assert!(
        regenerations.contains("idx_branch_regenerations_branch"),
        "the walk reads one branch's regenerations:\n{regenerations}"
    );

    let rearm = query_plan(&db, &rearm_candidate_jobs_sql(), Vec::new()).await;
    assert!(
        rearm.contains("SEARCH j USING INDEX idx_jobs_issue_id") && !rearm.contains("SCAN jobs"),
        "the boot re-arm is driven by the unresolved ISSUES and reaches their \
         jobs by index; driving it from `jobs` walks every job ever run:\n{rearm}"
    );
}

#[tokio::test]
async fn stale_bounded_input_is_not_a_rearm_candidate_after_a_newer_result() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 1).await;
    insert_failed_check(&db, "capacity", 1).await;
    db.execute_script(
        "UPDATE check_result_cache SET ran_at=1;
         INSERT INTO check_result_cache
           (project_id, tree_hash, input_hash, check_name, exit_code, passed,
            output_tail, duration_ms, ran_at, job_id, failure_kind, infra_failure_streak)
         VALUES('p-rev','tree','new-input','review',0,1,'passed',1,1,'j-prod',NULL,0);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    assert_eq!(
        bounded_rearm_candidates(&orch.db).await.unwrap(),
        Vec::new(),
        "rowid breaks equal-second ties, so an older capacity input on the same tree cannot remain latest"
    );
}

#[test]
fn a_capacity_refused_lane_is_due_only_once_room_appears() {
    use cairn_core::internal::orchestrator::lifecycle::review_push::capacity_relief_is_due;
    use cairn_fleet::occupancy::{MachineOccupancy, OccupancyForecast};
    let forecast = |relief_ms| {
        MachineOccupancy::Predicted(OccupancyForecast {
            relief_ms,
            blocking: "a sibling's rust-tests".to_string(),
            occupant_count: 1,
        })
    };
    assert!(!capacity_relief_is_due(&MachineOccupancy::Unforecastable));
    assert!(!capacity_relief_is_due(&forecast(30_000)));
    assert!(capacity_relief_is_due(&forecast(0)));
    assert!(capacity_relief_is_due(&MachineOccupancy::Idle));
}

#[tokio::test]
async fn startup_respawns_only_the_waves_a_restart_interrupted_and_resets_nothing() {
    async fn streak(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT infra_failure_streak FROM check_result_cache \
                             WHERE job_id='j-prod'",
                            (),
                        )
                        .await?;
                    rows.next().await?.expect("check result").i64(0)
                })
            })
            .await
            .unwrap()
    }
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Cut {
        Moving,
        Reconciled,
        SettledDuringStop,
    }
    for (cut, prepared, expected) in [
        (Cut::Moving, false, 0),
        (Cut::Reconciled, false, 1),
        (Cut::Reconciled, true, 1),
        (Cut::SettledDuringStop, true, 1),
    ] {
        let interrupted = cut != Cut::Moving;
        let db = test_db().await;
        seed(&db, "initial").await;
        attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
        if prepared {
            db.execute_script(
                "UPDATE turns SET state='running' WHERE id='t-prod';
                 UPDATE jobs SET status='running', current_turn_id='t-prod' WHERE id='j-prod';",
            )
            .await
            .unwrap();
        } else {
            insert_artifact(&db, "create-pr", 1).await;
        }
        insert_failed_check(
            &db,
            "infrastructure",
            cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,
        )
        .await;
        let orch = test_orchestrator(db);
        if prepared {
            cairn_core::internal::orchestrator::lifecycle::common::settle_turn_outcome(
                &orch,
                "t-prod",
                cairn_core::models::TurnState::Complete,
                None,
                cairn_db::stored_status::notifications::FailureOwner::Operator,
            )
            .unwrap();
        } else {
            let attempt =
                cairn_core::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
                    .unwrap();
            cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
                &orch,
                "j-prod",
                &attempt,
                "runtime_started",
                None,
            )
            .unwrap();
        }
        match cut {
            Cut::Moving => {}
            Cut::Reconciled => {
                cairn_core::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(
                    &orch,
                )
                .await;
            }
            Cut::SettledDuringStop => {
                orch.db
                    .local
                    .execute(
                        "UPDATE turn_end_check_attempts SET state='failed', reason=?1
                          WHERE id=(SELECT turn_end_check_attempt_id FROM jobs WHERE id='j-prod')",
                        (format!(
                            "{}: rust-lint and rust-tests were cancelled",
                            cairn_core::execution::checks_turn_end::RUNNER_STOP_CANCELLED_REASON
                        ),),
                    )
                    .await
                    .unwrap();
            }
        }

        assert_eq!(
            cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch)
                .await,
            expected,
            "{cut:?}, prepared={prepared}: a wave is owed only to an attempt the restart cut off"
        );
        assert_eq!(wave_scheduled(&orch, "j-prod"), interrupted);
        assert_eq!(
            streak(&orch).await,
            cairn_core::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,
            "a restart is not a fact about the lane, so its counter stands"
        );
    }
}

async fn insert_failed_check(db: &LocalDb, kind: &str, streak: i64) {
    db.execute_script(format!(
        "INSERT INTO check_result_cache
           (project_id, tree_hash, input_hash, check_name, exit_code, passed,
            output_tail, duration_ms, ran_at, job_id, failure_kind, infra_failure_streak)
         VALUES('p-rev','tree','input','review',-1,0,'failed',0,1,'j-prod','{kind}',{streak});"
    ))
    .await
    .unwrap();
}

async fn insert_open_pr(db: &LocalDb) {
    db.execute_script(
            "INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES('mr-rev','j-prod','p-rev','i-rev','t','b','main','open',1,1);",
        )
        .await
        .unwrap();
}

async fn insert_artifact(db: &LocalDb, artifact_type: &str, confirmed: i64) {
    db.execute_script(format!(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-rev','j-prod','{artifact_type}',1,'{{}}',1,'{artifact_type}',{confirmed},1,1);"
        ))
        .await
        .unwrap();
}

async fn insert_plan_chain(db: &LocalDb, latest: i64, confirmed: &[i64]) {
    let mut script = String::new();
    for version in 1..=latest {
        let flag = i64::from(confirmed.contains(&version));
        let stamp = version * 10;
        script.push_str(&format!(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-plan-{version}','j-prod','plan',1,'{{}}',{version},'plan',{flag},{stamp},{stamp});\n"
        ));
    }
    db.execute_script(&script).await.unwrap();
}

async fn run_pr_open(orch: &Orchestrator) {
    create_review_push_for_pr_open(orch, "i-rev", "b").await;
}

#[tokio::test]
async fn resolved_issue_artifact_rewrite_cannot_mint_a_review() {
    for resolution in [
        cairn_core::transitions::Resolution::Merged,
        cairn_core::transitions::Resolution::Closed,
    ] {
        let db = test_db().await;
        seed(&db, "initial").await;
        insert_artifact(&db, "create-pr", 1).await;
        let orch = test_orchestrator(db);
        let db = &orch.db.local;
        run_review_push(&orch).await;
        assert_eq!(pending(&orch, "j-watch").await.len(), 1);

        cairn_core::issues::crud::resolve(
            db,
            orch.services.clock.as_ref(),
            "i-rev",
            resolution,
            "device",
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO artifacts
             (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-rewrite','j-prod','create-pr',1,'{}',2,'create-pr',1,501,501);"
        ).await.unwrap();
        run_review_push(&orch).await;
        run_pr_open(&orch).await;
        let count = db.read(|conn| Box::pin(async move {
            let mut rows = conn.query(
                "SELECT COUNT(*) FROM attention_pushes WHERE key = 'review:cairn://p/prj/7'", ()).await?;
            Ok(rows.next().await?.unwrap().get::<i64>(0)?)
        })).await.unwrap();
        assert_eq!(
            count, 1,
            "resolution must not mint even a subsequently retired row"
        );
        assert!(pending(&orch, "j-watch").await.is_empty());

        cairn_core::issues::crud::unresolve(db, orch.services.clock.as_ref(), "i-rev")
            .await
            .unwrap();
        for (status, stamp) in [("active", 502), ("backlog", 503)] {
            db.execute(
                "UPDATE issues SET status = ?1 WHERE id = 'i-rev'",
                (status,),
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE artifacts SET updated_at = updated_at + 1 WHERE id = 'a-rewrite'",
                (),
            )
            .await
            .unwrap();
            run_review_push(&orch).await;
            assert_eq!(
                pending(&orch, "j-watch").await.len(),
                1,
                "reopened {status} issue mints"
            );
            assert_eq!(
                latest_push_fingerprint(db, "j-watch", REVIEW_KEY)
                    .await
                    .unwrap(),
                Some(Some(format!("artifact:2:{stamp}"))),
                "the changed state is minted, not just an older pending row"
            );
        }
    }
}

#[tokio::test]
async fn work_idle_with_unconfirmed_create_pr_artifact_pushes_review() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 0).await;
    let orch = test_orchestrator(db);

    cairn_core::internal::orchestrator::lifecycle::review_push::evaluate_resume_gate(
        &orch, "i-rev", "j-prod",
    )
    .await;
    assert!(pending(&orch, "j-watch").await.is_empty());

    run_review_push(&orch).await;

    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(watcher.len(), 1);
    assert_eq!(watcher[0].key, REVIEW_KEY);
    assert!(watcher[0].content_ref.contains("/builder/"));
    assert!(pending(&orch, "j-prod").await.is_empty());
}

#[tokio::test]
async fn work_idle_without_reviewable_output_no_push() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "plan", 1).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;

    assert!(pending(&orch, "j-watch").await.is_empty());
}

#[tokio::test]
async fn a_confirmed_plans_superseded_versions_are_not_reviewable() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_plan_chain(&db, 5, &[5]).await;
    let orch = test_orchestrator(db);

    assert_eq!(
        cairn_core::internal::orchestrator::lifecycle::review_push::review_artifact_ref(
            &orch.db.local,
            "prj",
            7,
            "j-prod"
        )
        .await
        .unwrap(),
        None,
        "a superseded unconfirmed version must not stand in for the confirmed latest"
    );

    run_review_push(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "a later trigger edge mints no review push for a confirmed plan"
    );

    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "the startup re-arm does not treat a confirmed plan as reviewable output"
    );
}

#[tokio::test]
async fn an_unconfirmed_latest_plan_version_is_the_reviewable_ref() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_plan_chain(&db, 5, &[]).await;
    let orch = test_orchestrator(db);

    let cairn_core::internal::orchestrator::lifecycle::review_push::ReviewableRef {
        content_ref,
        fingerprint,
        ..
    } = cairn_core::internal::orchestrator::lifecycle::review_push::review_artifact_ref(
        &orch.db.local,
        "prj",
        7,
        "j-prod",
    )
    .await
    .unwrap()
    .expect("an unconfirmed latest plan is reviewable");
    assert_eq!(content_ref, "cairn://p/prj/7/1/builder/plan");
    assert_eq!(fingerprint, "artifact:5:50");

    run_review_push(&orch).await;
    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(watcher.len(), 1);
    assert_eq!(watcher[0].content_ref, content_ref);
    assert_eq!(
        latest_push_fingerprint(&orch.db.local, "j-watch", REVIEW_KEY)
            .await
            .unwrap(),
        Some(Some("artifact:5:50".to_string()))
    );
}

#[tokio::test]
async fn the_first_handoff_wakes_the_parent_even_beside_a_message() {
    let orch = seed_plan_under_parent().await;
    builder_turn(&orch).await;
    let direct = builder_messages_parent(&orch, "m-handoff", 200).await;
    run_review_push(&orch).await;

    let mut waking = waking_keys(&orch, "j-coord").await;
    waking.sort();
    assert_eq!(waking, vec![direct, REVIEW_KEY.to_string()]);
}

#[tokio::test]
async fn confirming_a_reviewed_plan_does_not_rewake_on_the_next_edge() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_plan_chain(&db, 5, &[]).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;
    let first = pending(&orch, "j-watch").await;
    assert_eq!(first.len(), 1);
    stamp_delivered(&orch.db.local, &[first[0].id.clone()], "ev-1")
        .await
        .unwrap();

    orch.db
        .local
        .execute_script(
            "UPDATE artifacts SET confirmed = 1, updated_at = 60 WHERE id = 'a-plan-5';",
        )
        .await
        .unwrap();
    run_review_push(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "confirmation resolves the review; it must not read as a changed reviewable state"
    );
}

#[tokio::test]
async fn successive_work_idles_collapse_to_one_undelivered() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;
    run_review_push(&orch).await;

    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
}

#[tokio::test]
async fn unchanged_fingerprint_skips_review_even_after_delivery() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;
    let first = pending(&orch, "j-watch").await;
    assert_eq!(first.len(), 1);

    stamp_delivered(&orch.db.local, &[first[0].id.clone()], "ev-1")
        .await
        .unwrap();
    assert!(pending(&orch, "j-watch").await.is_empty());

    run_review_push(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "an unchanged reviewable state must not re-create a review push"
    );
}

#[tokio::test]
async fn changed_diffstat_creates_new_review_after_delivery() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;
    let first = pending(&orch, "j-watch").await;
    assert_eq!(first.len(), 1);
    stamp_delivered(&orch.db.local, &[first[0].id.clone()], "ev-1")
        .await
        .unwrap();

    orch.db
        .local
        .execute_script("UPDATE merge_requests SET additions=10, deletions=2 WHERE id='mr-rev';")
        .await
        .unwrap();
    run_review_push(&orch).await;
    let second = pending(&orch, "j-watch").await;
    assert_eq!(second.len(), 1, "a changed diffstat re-creates the review");
    assert_ne!(second[0].id, first[0].id);
}

#[tokio::test]
async fn a_batch_member_holds_its_parents_review_wake_until_it_leaves() {
    for status in ["batched", "rebasing"] {
        let db = test_db().await;
        seed(&db, "initial").await;
        insert_open_pr(&db).await;
        db.execute_script(format!(
            "INSERT INTO batch_merge_members(id,project_id,merge_request_id,execution_id,job_id,
                    head_sha,merge_method,actor_kind,surface,notification_destination,enrolled_at,
                    updated_at,status)
             SELECT 'member','p-rev','mr-rev',execution_id,id,'h1','squash','agent',
                    'agent-resource-write','',1,1,'{status}' FROM jobs WHERE id = 'j-prod';"
        ))
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        run_review_push(&orch).await;
        assert!(pending(&orch, "j-watch").await.is_empty(), "{status}");

        orch.db
            .local
            .execute_script(
                "UPDATE batch_merge_members SET status = 'cancelled', outcome = 'left the batch';",
            )
            .await
            .unwrap();
        run_review_push(&orch).await;
        assert_eq!(pending(&orch, "j-watch").await.len(), 1, "{status}");
    }
}

#[tokio::test]
async fn mergeability_only_change_does_not_refire_review() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;
    let first = pending(&orch, "j-watch").await;
    assert_eq!(first.len(), 1);
    stamp_delivered(&orch.db.local, &[first[0].id.clone()], "ev-1")
        .await
        .unwrap();

    orch.db
            .local
            .execute_script(
                "UPDATE merge_requests SET github_mergeable='MERGEABLE', updated_at=999 WHERE id='mr-rev';",
            )
            .await
            .unwrap();
    run_review_push(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "a mergeability-only settle must not re-create a review push"
    );
}

#[tokio::test]
async fn pr_open_with_quiescent_producer_pushes_one_review() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    run_pr_open(&orch).await;

    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(watcher.len(), 1);
    assert_eq!(watcher[0].key, REVIEW_KEY);
    assert!(watcher[0]
        .content_ref
        .starts_with("cairn://p/prj/7/1/builder"));
    assert!(pending(&orch, "j-prod").await.is_empty());
}

#[tokio::test]
async fn pr_open_with_running_producer_does_not_push() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    db.execute_script("UPDATE turns SET state='running' WHERE id='t-prod';")
        .await
        .unwrap();
    let orch = test_orchestrator(db);

    run_pr_open(&orch).await;

    assert!(pending(&orch, "j-watch").await.is_empty());
}

#[tokio::test]
async fn pr_open_self_suspended_producer_does_not_push() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    db.execute_script(
        "UPDATE turns SET state='yielded', yield_reason='dependency_wait' WHERE id='t-prod';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    run_pr_open(&orch).await;

    assert!(pending(&orch, "j-watch").await.is_empty());
}

#[tokio::test]
async fn pr_open_resolves_builder_by_branch_not_mr_job() {
    let db = test_db().await;
    seed(&db, "initial").await;
    db.execute_script(
            "INSERT INTO jobs(id, project_id, issue_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES('j-prnode','p-rev','i-rev','blocked','pr','pr',1,1);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES('mr-rev','j-prnode','p-rev','i-rev','t','b','main','open',1,1);",
        )
        .await
        .unwrap();
    let orch = test_orchestrator(db);

    run_pr_open(&orch).await;

    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(
        watcher.len(),
        1,
        "must resolve the builder by source_branch and fire, not gate on the blocked pr-node"
    );
    assert_eq!(watcher[0].key, REVIEW_KEY);
}

#[tokio::test]
async fn pr_open_changed_head_sha_refires_even_with_same_diffstat() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    db.execute_script("UPDATE merge_requests SET head_sha='sha-aaa' WHERE id='mr-rev';")
        .await
        .unwrap();
    let orch = test_orchestrator(db);

    run_pr_open(&orch).await;
    let first = pending(&orch, "j-watch").await;
    assert_eq!(first.len(), 1);
    stamp_delivered(&orch.db.local, &[first[0].id.clone()], "ev-1")
        .await
        .unwrap();

    orch.db
        .local
        .execute_script("UPDATE merge_requests SET head_sha='sha-bbb' WHERE id='mr-rev';")
        .await
        .unwrap();
    run_pr_open(&orch).await;
    let second = pending(&orch, "j-watch").await;
    assert_eq!(
        second.len(),
        1,
        "a changed head SHA must re-create the review even with an unchanged diffstat"
    );
    assert_ne!(second[0].id, first[0].id);
    stamp_delivered(&orch.db.local, &[second[0].id.clone()], "ev-2")
        .await
        .unwrap();

    let acceptance = |project: &str, branch: &str, before: &str, after: &str| {
        format!(
            "INSERT INTO branch_advance_acceptances
               (id, project_id, store_path, branch, head_before, head_after, base_branch,
                base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                status, created_at)
             VALUES('acc-{project}-{branch}-{after}','{project}','/store','{branch}','{before}',
                    '{after}','main','base','op','[]','[]','accepted',1);"
        )
    };
    let comparison = |branch: &str, before: &str, after: &str, outcome: &str| {
        let reason = if outcome == "unreadable" {
            "'budget'"
        } else {
            "NULL"
        };
        format!(
            "INSERT INTO replay_comparisons
               (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason,
                observed_ms)
             VALUES('p-rev','/store','{branch}','{before}','{after}','{outcome}',{reason},1);"
        )
    };
    let replay = |before: &str, after: &str, outcome: Option<&str>| {
        let mut script = acceptance("p-rev", "b", before, after);
        script.push_str(&format!(
            "UPDATE merge_requests SET head_sha='{after}' WHERE id='mr-rev';"
        ));
        if let Some(outcome) = outcome {
            script.push_str(&comparison("b", before, after, outcome));
        }
        script
    };
    for (before, after, outcome) in [
        ("sha-bbb", "sha-r1", None),
        ("sha-r1", "sha-r2", Some("unchanged")),
        ("sha-r2", "sha-r3", Some("unreadable")),
    ] {
        let mut script = replay(before, after, outcome);
        script.push_str(&comparison("other", before, after, "changed"));
        orch.db.local.execute_script(script).await.unwrap();
        run_pr_open(&orch).await;
        assert!(
            pending(&orch, "j-watch").await.is_empty(),
            "a patch-preserving replay to {after} must not re-wake the reviewers"
        );
    }

    let mut regenerable = replay("sha-r3", "sha-g1", Some("changed"));
    regenerable.push_str(
        "UPDATE replay_comparisons SET regenerable_only = 1
          WHERE bookmark = 'b' AND after_commit = 'sha-g1';
         INSERT INTO branch_regenerations
           (project_id, store_path, bookmark, install_group, rule_json, stale_json,
            installed_head, base_commit, state, created_ms, updated_ms)
           VALUES('p-rev','/store','b','g','{\"paths\":[\"x\"]}','[]','sha-g1','base','pending',1,1);",
    );
    for (script, step) in [
        (
            regenerable.as_str(),
            "a replay that changed only regenerable paths",
        ),
        (
            "UPDATE branch_regenerations SET state = 'succeeded', commit_id = 'sha-g2';
             UPDATE merge_requests SET head_sha='sha-g2' WHERE id='mr-rev';",
            "the commit that regenerated them",
        ),
    ] {
        orch.db.local.execute_script(script).await.unwrap();
        run_pr_open(&orch).await;
        assert!(
            pending(&orch, "j-watch").await.is_empty(),
            "{step} must not re-wake the reviewers"
        );
    }

    orch.db
        .local
        .execute_script(replay("sha-g2", "sha-r4", Some("changed")))
        .await
        .unwrap();
    run_pr_open(&orch).await;
    let changed = pending(&orch, "j-watch").await;
    assert_eq!(changed.len(), 1, "a changed replay must re-fire the review");
    stamp_delivered(&orch.db.local, &[changed[0].id.clone()], "ev-3")
        .await
        .unwrap();

    let mut owner_commit = String::from(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p-other','w','Other','oth','/tmp/other',1,1);",
    );
    owner_commit.push_str(&acceptance("p-rev", "other", "sha-r4", "sha-ccc"));
    owner_commit.push_str(&acceptance("p-other", "b", "sha-r4", "sha-ccc"));
    owner_commit.push_str("UPDATE merge_requests SET head_sha='sha-ccc' WHERE id='mr-rev';");
    orch.db.local.execute_script(owner_commit).await.unwrap();
    run_pr_open(&orch).await;
    let owner = pending(&orch, "j-watch").await;
    assert_eq!(owner.len(), 1, "an owner commit after replays must re-fire");
    assert_eq!(
        latest_push_fingerprint(&orch.db.local, "j-watch", REVIEW_KEY)
            .await
            .unwrap(),
        Some(Some("sha:sha-ccc".to_string()))
    );
}

#[tokio::test]
async fn pr_open_and_node_idle_share_one_creator() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    run_pr_open(&orch).await;
    let after_pr_open = pending(&orch, "j-watch").await;
    assert_eq!(after_pr_open.len(), 1);
    let row_id = after_pr_open[0].id.clone();

    run_review_push(&orch).await;
    let after_idle = pending(&orch, "j-watch").await;
    assert_eq!(after_idle.len(), 1);
    assert_eq!(
        after_idle[0].id, row_id,
        "both edges share one push row keyed review:{{issue}}"
    );
}

#[tokio::test]
async fn pr_open_after_idle_artifact_push_supersedes_to_pr_fingerprint() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 1).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;
    let after_idle = pending(&orch, "j-watch").await;
    assert_eq!(after_idle.len(), 1);
    let idle_row = after_idle[0].id.clone();
    let idle_fp = latest_push_fingerprint(&orch.db.local, "j-watch", REVIEW_KEY)
        .await
        .unwrap()
        .flatten()
        .unwrap();
    assert!(
        idle_fp.starts_with("artifact:"),
        "idle edge fingerprints on the artifact, got {idle_fp}"
    );

    insert_open_pr(&orch.db.local).await;

    run_pr_open(&orch).await;
    let after_open = pending(&orch, "j-watch").await;
    assert_eq!(
        after_open.len(),
        1,
        "supersede-by-key collapses the idle and PR-open pushes to one undelivered row"
    );
    assert_eq!(
        after_open[0].id, idle_row,
        "the PR-open push supersedes the idle push in place (same review:{{issue}} key)"
    );
    assert_eq!(
        after_open[0].wake,
        Wake::Wake,
        "the superseding review is rousing, so an idle watcher is woken"
    );
    let open_fp = latest_push_fingerprint(&orch.db.local, "j-watch", REVIEW_KEY)
        .await
        .unwrap()
        .flatten()
        .unwrap();
    assert!(
        open_fp.starts_with("pr:"),
        "the PR-open edge fingerprints on the open PR, got {open_fp}"
    );
}

#[tokio::test]
async fn in_flight_turn_end_checks_do_not_defer_the_review() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    let slot = orch
        .try_begin_turn_end_checks("j-prod", "a-running")
        .expect("the slot is free");
    run_review_push(&orch).await;
    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(
        watcher.len(),
        1,
        "an in-flight turn-end suite must not hold the review"
    );
    assert_eq!(watcher[0].wake, Wake::Wake);
    assert!(pending(&orch, "j-prod").await.is_empty());

    drop(slot);
    run_review_push(&orch).await;
    assert_eq!(
        pending(&orch, "j-watch").await.len(),
        1,
        "check completion re-evaluates idempotently without duplicating the wake"
    );
}

#[tokio::test]
async fn transient_action_run_defers_then_blocked_fires() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    orch.db
        .local
        .execute_script(
            "INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at)
             VALUES('ar-pr','e-rev','pr','builtin:pr','i-rev','p-rev','running',1);",
        )
        .await
        .unwrap();
    run_review_push(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "a transient pr action_run must hold the review"
    );

    orch.db
        .local
        .execute_script("UPDATE action_runs SET status='blocked' WHERE id='ar-pr';")
        .await
        .unwrap();
    run_review_push(&orch).await;
    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
}

fn pr_node() -> cairn_core::models::RecipeNode {
    cairn_core::models::RecipeNode {
        id: "pr".into(),
        name: "pr".into(),
        node_type: cairn_core::models::RecipeNodeType::Pr,
        position: cairn_core::models::NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config: None,
        action_config: None,
        checkpoint_config: None,
        artifact_config: None,
        condition_config: None,
        decision_config: None,
        context_config: None,
    }
}

async fn seed_pr_action_running() -> Orchestrator {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 1).await;
    insert_open_pr(&db).await;
    db.execute_script(
        "INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, parent_job_id, status, created_at)
         VALUES('ar-pr','e-rev','pr','builtin:pr','i-rev','p-rev','j-prod','running',1);",
    )
    .await
    .unwrap();
    test_orchestrator(db)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pr_action_reaching_its_gate_after_the_turn_end_wave_wakes_the_reviewer() {
    let orch = seed_pr_action_running().await;
    run_review_push(&orch).await;
    run_pr_open(&orch).await;
    assert!(pending(&orch, "j-watch").await.is_empty());

    cairn_core::execution::actions::complete_action_run(
        &orch,
        "ar-pr",
        &pr_node(),
        Some(serde_json::json!({"pr_url": "https://github.com/o/r/pull/7"})),
    )
    .await
    .unwrap();

    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(watcher.len(), 1, "the gate is a readiness edge");
    assert_eq!(watcher[0].key, REVIEW_KEY);
    assert_eq!(watcher[0].wake, Wake::Wake);
    assert!(pending(&orch, "j-prod").await.is_empty());

    run_review_push(&orch).await;
    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_action_run_with_reviewable_output_wakes_the_reviewer() {
    let orch = seed_pr_action_running().await;
    run_review_push(&orch).await;
    assert!(pending(&orch, "j-watch").await.is_empty());

    let runtime = cairn_core::internal::workflow_host::runtime(&orch);
    tokio::task::spawn_blocking(move || {
        cairn_workflow::advancement::mark_action_run_failed(&runtime, "ar-pr", "forge refused")
    })
    .await
    .unwrap()
    .unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let watcher = loop {
        let watcher = pending(&orch, "j-watch").await;
        if !watcher.is_empty() || std::time::Instant::now() > deadline {
            break watcher;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(watcher.len(), 1, "the failed run is a readiness edge");
    assert_eq!(watcher[0].wake, Wake::Wake);
}

#[tokio::test]
async fn turn_end_cancel_resolves_immediately_when_already_cancelled() {
    use cairn_core::internal::orchestrator::TurnEndCancel;
    let cancel = TurnEndCancel::default();
    assert!(!cancel.is_cancelled());
    cancel.cancel(cairn_core::internal::orchestrator::TurnEndCancelReason::IssueResolved);
    assert!(cancel.is_cancelled());
    let reason = tokio::time::timeout(std::time::Duration::from_secs(1), cancel.cancelled())
        .await
        .expect("an already-cancelled token resolves without blocking");
    assert_eq!(
        reason,
        cairn_core::internal::orchestrator::TurnEndCancelReason::IssueResolved
    );
}

#[tokio::test]
async fn turn_end_cancel_wakes_a_parked_waiter() {
    use cairn_core::internal::orchestrator::TurnEndCancel;
    let cancel = TurnEndCancel::default();
    let waiter = {
        let cancel = cancel.clone();
        cairn_common::task::spawn(async move { cancel.cancelled().await })
    };
    tokio::task::yield_now().await;
    cancel.cancel(cairn_core::internal::orchestrator::TurnEndCancelReason::BranchAdvanced);
    let reason = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("cancel wakes the parked waiter")
        .expect("the waiter task joins cleanly");
    assert_eq!(
        reason,
        cairn_core::internal::orchestrator::TurnEndCancelReason::BranchAdvanced
    );
}

#[tokio::test]
async fn cancel_turn_end_checks_signals_the_in_flight_token() {
    let db = test_db().await;
    let orch = test_orchestrator(db);

    let slot = orch
        .try_begin_turn_end_checks("j-prod", "a-first")
        .expect("first claim wins the single-flight slot");
    assert!(
        orch.try_begin_turn_end_checks("j-prod", "a-second")
            .is_err(),
        "a second claim while one is in flight is refused"
    );
    assert!(!slot.is_cancelled());

    orch.cancel_turn_end_checks(
        "j-prod",
        cairn_core::internal::orchestrator::TurnEndCancelReason::IssueResolved,
    );
    assert!(
        slot.is_cancelled(),
        "the cancel lever signals the in-flight suite's token"
    );
    assert_eq!(
        slot.cancel().cancelled().await,
        cairn_core::internal::orchestrator::TurnEndCancelReason::IssueResolved,
        "the cause travels with the cancellation signal"
    );
    orch.cancel_turn_end_checks(
        "j-prod",
        cairn_core::internal::orchestrator::TurnEndCancelReason::BranchAdvanced,
    );
    assert_eq!(
        slot.cancel().cancelled().await,
        cairn_core::internal::orchestrator::TurnEndCancelReason::IssueResolved,
        "a later producer cannot overwrite the cause that cancelled the wave"
    );

    drop(slot);
    orch.cancel_turn_end_checks(
        "j-prod",
        cairn_core::internal::orchestrator::TurnEndCancelReason::BranchAdvanced,
    );
    assert!(orch.try_begin_turn_end_checks("j-prod", "a-third").is_ok());
}

#[tokio::test]
async fn branch_advance_cancels_the_in_flight_review_suite() {
    let db = test_db().await;
    let orch = test_orchestrator(db);

    let slot = orch
        .try_begin_turn_end_checks("j-prod", "a-advanced")
        .expect("claim the job's single-flight slot");
    assert!(!slot.is_cancelled());

    cairn_core::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-prod",
        cairn_core::execution::checks::BranchAdvance::Commit,
    )
    .await;
    assert!(
        slot.is_cancelled(),
        "a sealed commit cancels the in-flight review suite for the job"
    );

    drop(slot);
    cairn_core::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-prod",
        cairn_core::execution::checks::BranchAdvance::Commit,
    )
    .await;
    assert!(orch.try_begin_turn_end_checks("j-prod", "a-after").is_ok());
}

#[tokio::test]
async fn a_base_replay_that_keeps_the_patch_keeps_the_wave_and_a_commit_withdraws_it() {
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);
    let kept = cairn_core::execution::checks::BranchAdvance::BaseReplay {
        comparison: cairn_core::internal::orchestrator::base_advance::ReplayComparison::Unchanged,
    };

    let wave = orch
        .try_begin_turn_end_checks("j-prod", "a-kept")
        .expect("claim the wave's single-flight slot");
    for _ in 0..4 {
        cairn_core::execution::checks::cancel_stale_review_on_branch_advance(
            &orch,
            "j-prod",
            kept.clone(),
        )
        .await;
    }
    assert!(
        !wave.is_cancelled(),
        "four patch-preserving base advances withdraw nothing"
    );
    assert!(orch.turn_end_checks_in_flight("j-prod"));
    drop(wave);
    assert!(
        !wave_scheduled(&orch, "j-prod"),
        "a wave that finished on its own head arms no successor"
    );

    for advance in [
        cairn_core::execution::checks::BranchAdvance::Commit,
        cairn_core::execution::checks::BranchAdvance::BaseReplay {
            comparison:
                cairn_core::internal::orchestrator::base_advance::ReplayComparison::Changed {
                    gained_paths: Vec::new(),
                },
        },
    ] {
        let db = test_db().await;
        seed(&db, "initial").await;
        attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
        let orch = test_orchestrator(db);
        let wave = orch
            .try_begin_turn_end_checks("j-prod", "a-withdrawn")
            .expect("the slot is free");
        cairn_core::execution::checks::cancel_stale_review_on_branch_advance(
            &orch,
            "j-prod",
            advance.clone(),
        )
        .await;
        assert!(
            wave.is_cancelled(),
            "{advance:?} changes the patch and withdraws the wave"
        );
        drop(wave);
        assert!(
            wave_scheduled(&orch, "j-prod"),
            "{advance:?} arms one successor for the tree that replaced the stale one"
        );
    }
}

#[tokio::test]
async fn unreadable_replay_keeps_the_wave_until_a_later_changed_comparison() {
    use cairn_core::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use cairn_core::internal::orchestrator::base_advance::ReplayComparison;
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);
    let wave = orch
        .try_begin_turn_end_checks("j-prod", "a-unreadable")
        .unwrap();
    for reason in ["store read failed"] {
        cancel_stale_review_on_branch_advance(
            &orch,
            "j-prod",
            BranchAdvance::BaseReplay {
                comparison: ReplayComparison::Unreadable {
                    reason: reason.to_string(),
                },
            },
        )
        .await;
        assert!(!wave.is_cancelled(), "{reason} is not evidence of change");
        assert!(orch.turn_end_checks_in_flight("j-prod"));
    }
    drop(wave);
    assert!(
        !wave_scheduled(&orch, "j-prod"),
        "releasing a kept wave must not arm a successor"
    );
    let wave = orch
        .try_begin_turn_end_checks("j-prod", "a-changed")
        .expect("the kept wave released its slot without a successor");
    cancel_stale_review_on_branch_advance(
        &orch,
        "j-prod",
        BranchAdvance::BaseReplay {
            comparison: ReplayComparison::Changed {
                gained_paths: Vec::new(),
            },
        },
    )
    .await;
    assert!(wave.is_cancelled());
}

async fn seed_branch_sharers(db: &LocalDb) {
    db.execute_script(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES('p-rev','w','Project','prj','/tmp/repo',1,1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('i-rev','p-rev',7,'Rev','active','active','none',1,1);
        INSERT INTO jobs(id, project_id, issue_id, status, node_name, branch, created_at, updated_at)
          VALUES('j-node','p-rev','i-rev','running','builder','agent/shared',1,1);
        INSERT INTO jobs(id, project_id, issue_id, status, node_name, branch, created_at, updated_at)
          VALUES('j-task','p-rev','i-rev','running','task','agent/shared',1,1);
        INSERT INTO jobs(id, project_id, issue_id, status, node_name, branch, created_at, updated_at)
          VALUES('j-other','p-rev','i-rev','running','sibling','agent/other',1,1);

        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES('p-far','w','Far','FAR','/tmp/far',1,1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('i-far','p-far',7,'Far','active','active','none',1,1);
        INSERT INTO jobs(id, project_id, issue_id, status, node_name, branch, created_at, updated_at)
          VALUES('j-far','p-far','i-far','running','builder','agent/shared',1,1);
        ",
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_commit_supersedes_every_review_suite_on_the_same_branch() {
    let db = test_db().await;
    seed_branch_sharers(&db).await;
    let orch = test_orchestrator(db);

    let node = orch.try_begin_turn_end_checks("j-node", "a-node").unwrap();
    let other = orch
        .try_begin_turn_end_checks("j-other", "a-other")
        .unwrap();

    cairn_core::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-task",
        cairn_core::execution::checks::BranchAdvance::Commit,
    )
    .await;

    assert!(
        node.is_cancelled(),
        "a task's commit supersedes the wave of the node whose branch it shares"
    );
    assert!(
        !other.is_cancelled(),
        "a job on a different branch keeps its wave: its inputs did not change"
    );
}

#[tokio::test]
async fn a_commit_spares_a_same_named_branch_in_another_project() {
    let db = test_db().await;
    seed_branch_sharers(&db).await;
    let orch = test_orchestrator(db);

    let near = orch.try_begin_turn_end_checks("j-node", "a-near").unwrap();
    let far = orch.try_begin_turn_end_checks("j-far", "a-far").unwrap();

    cairn_core::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-task",
        cairn_core::execution::checks::BranchAdvance::Commit,
    )
    .await;

    assert!(
        near.is_cancelled(),
        "the branch's own project still supersedes as before"
    );
    assert!(
        !far.is_cancelled(),
        "another project's identically named branch is a different tree"
    );
}

#[tokio::test]
async fn a_branchless_job_still_cancels_its_own_suite() {
    let db = test_db().await;
    let orch = test_orchestrator(db);

    let own = orch
        .try_begin_turn_end_checks("j-unknown", "a-own")
        .unwrap();
    cairn_core::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-unknown",
        cairn_core::execution::checks::BranchAdvance::Commit,
    )
    .await;
    assert!(own.is_cancelled());
}

async fn set_prod_head_turn(db: &LocalDb, state: &str, reason: Option<&str>) {
    let reason = reason
        .map(|r| format!("'{r}'"))
        .unwrap_or_else(|| "NULL".to_string());
    db.execute_script(format!(
        "DELETE FROM turns WHERE job_id='j-prod';
         INSERT INTO turns(id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at)
           VALUES('t-prod','s-prod','j-prod',1,'{state}',{reason},'initial',1,1);"
    ))
    .await
    .unwrap();
}

// WHY: The detached wave cannot release its slot until this current-thread test yields.
fn wave_scheduled(orch: &Orchestrator, job_id: &str) -> bool {
    orch.turn_end_checks_in_flight(job_id)
}

#[tokio::test]
async fn a_delegated_sub_agents_turn_end_schedules_no_review_wave() {
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    db.execute_script(
        "INSERT INTO jobs(id, execution_id, parent_job_id, project_id, issue_id, status,
                          uri_segment, node_name, branch, task_index, created_at, updated_at)
           VALUES('j-task','e-rev','j-prod','p-rev','i-rev','complete','explore','Explore','b',0,1,1);
         INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES('t-task','s-task','j-task',1,'complete','initial',1,1);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    spawn_turn_end_checks(&orch, "j-task", None);
    assert!(
        !wave_scheduled(&orch, "j-task"),
        "a sub-agent task ships no PR, so its turn end runs no review cadence"
    );

    spawn_turn_end_checks(&orch, "j-prod", None);
    assert!(
        wave_scheduled(&orch, "j-prod"),
        "the builder whose branch ships the PR still runs its review cadence"
    );
}

#[tokio::test]
async fn only_the_node_whose_branch_ships_runs_the_review_cadence() {
    for (role, expected) in [
        (NodeRole::Builder, true),
        (NodeRole::Planner, false),
        (NodeRole::Review, false),
    ] {
        let db = test_db().await;
        seed(&db, "initial").await;
        attach_build_topology(&db, "j-prod", role).await;
        let orch = test_orchestrator(db);

        spawn_turn_end_checks(&orch, "j-prod", None);
        assert_eq!(
            wave_scheduled(&orch, "j-prod"),
            expected,
            "a node's review cadence follows its recipe topology"
        );
    }
}

#[tokio::test]
async fn startup_rearm_recovers_the_wake_for_a_gated_job_that_ships_no_pr() {
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Planner).await;
    db.execute_script(
        "UPDATE jobs SET status='blocked', branch=NULL WHERE id='j-prod';
         INSERT INTO artifacts(id, job_id, artifact_type, confirmed, data, version,
                               output_name, created_at, updated_at)
           VALUES('a-plan','j-prod','plan',0,'{}',1,'plan',1,1);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);

    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;

    assert!(
        !wave_scheduled(&orch, "j-prod"),
        "a planner's branch ships no PR, so the re-arm schedules no check wave for it"
    );
    let pending = list_pending(&orch.db.local, "j-watch").await.unwrap();
    let review: Vec<&Push> = pending.iter().filter(|p| p.key == REVIEW_KEY).collect();
    assert_eq!(
        review.len(),
        1,
        "the watcher's wake is re-derived directly, not through the cadence"
    );
    assert_eq!(review[0].wake, Wake::Wake);
    assert!(
        review[0].content_ref.ends_with("/plan"),
        "the watcher is pointed at the plan awaiting confirmation, got {}",
        review[0].content_ref
    );
}

#[tokio::test]
async fn every_settled_status_is_a_rearm_candidate() {
    for status in ["idle", "complete", "failed", "blocked", "cancelled"] {
        let db = test_db().await;
        seed(&db, "initial").await;
        attach_build_topology(&db, "j-prod", NodeRole::Planner).await;
        db.execute_script(format!(
            "UPDATE jobs SET status='{status}', branch=NULL WHERE id='j-prod';
             INSERT INTO artifacts(id, job_id, artifact_type, confirmed, data, version,
                                   output_name, created_at, updated_at)
               VALUES('a-plan','j-prod','plan',0,'{{}}',1,'plan',1,1);"
        ))
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;

        let pending = list_pending(&orch.db.local, "j-watch").await.unwrap();
        assert_eq!(
            pending.iter().filter(|p| p.key == REVIEW_KEY).count(),
            1,
            "a settled '{status}' job owning reviewable output must reach its watcher"
        );
    }
}

#[tokio::test]
async fn a_detached_rearm_converges_and_stays_convergent_across_boots() {
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Planner).await;
    db.execute_script(
        "UPDATE jobs SET status='blocked', branch=NULL WHERE id='j-prod';
         INSERT INTO artifacts(id, job_id, artifact_type, confirmed, data, version,
                               output_name, created_at, updated_at)
           VALUES('a-plan','j-prod','plan',0,'{}',1,'plan',1,1);",
    )
    .await
    .unwrap();
    let orch = std::sync::Arc::new(test_orchestrator(db));

    async fn review_wakes(orch: &Orchestrator) -> Vec<String> {
        list_pending(&orch.db.local, "j-watch")
            .await
            .unwrap()
            .into_iter()
            .filter(|push| push.key == REVIEW_KEY)
            .map(|push| push.content_ref)
            .collect()
    }

    let first_waves = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch)
                .await
        })
    }
    .await
    .expect("the background re-arm task runs to completion");
    assert_eq!(
        first_waves, 0,
        "a settled job with no interrupted wave and no dormant lane due owes no wave"
    );
    let after_first = review_wakes(&orch).await;
    assert_eq!(
        after_first.len(),
        1,
        "a detached re-arm must reach the watcher exactly as a blocking one did"
    );

    let second_waves =
        cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    assert_eq!(
        second_waves, first_waves,
        "the candidate set is a function of stored state, not of how many boots ran"
    );
    assert_eq!(
        review_wakes(&orch).await,
        after_first,
        "re-running the re-arm must not duplicate or move the watcher's wake"
    );
}

#[tokio::test]
async fn a_wave_is_never_armed_for_a_resolved_issue_or_a_cancelled_job() {
    for (script, why) in [
        (
            "UPDATE issues SET status='merged' WHERE id='i-rev';",
            "a merged issue has no tree left to review",
        ),
        (
            "UPDATE issues SET status='closed' WHERE id='i-rev';",
            "a closed issue has no tree left to review",
        ),
        (
            "UPDATE jobs SET status='cancelled' WHERE id='j-prod';",
            "a cancelled job's work was withdrawn",
        ),
    ] {
        let db = test_db().await;
        seed(&db, "initial").await;
        attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
        db.execute_script(script).await.unwrap();
        let orch = test_orchestrator(db);

        spawn_turn_end_checks(&orch, "j-prod", None);
        assert!(!wave_scheduled(&orch, "j-prod"), "{why}");
    }
}

#[tokio::test]
async fn resolving_an_issue_cancels_its_jobs_turn_end_checks() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);

    let slot = orch
        .try_begin_turn_end_checks("j-prod", "a-resolving")
        .expect("claim the builder job's slot");
    assert!(!slot.is_cancelled());

    cairn_core::execution::checks_turn_end::cancel_turn_end_checks_for_issue(
        &orch,
        &orch.db.local,
        "i-rev",
    )
    .await
    .unwrap();

    assert!(
        slot.is_cancelled(),
        "resolving issue i-rev quits its builder job's in-flight suite"
    );
    drop(slot);
    assert!(
        !wave_scheduled(&orch, "j-prod"),
        "a wave cancelled because its issue resolved owes no successor"
    );
}

#[tokio::test]
async fn repeated_turn_ends_preserve_attempt_history_and_current_ordering() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);

    let owner = cairn_core::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
        .expect("persist owner attempt");
    cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
        &orch, "j-prod", &owner, "claimed", None,
    )
    .expect("claim owner");
    let successor =
        cairn_core::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
            .expect("persist successor attempt");
    cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
        &orch,
        "j-prod",
        &successor,
        "superseded",
        Some("owner remains active"),
    )
    .expect("terminalize successor");

    let rows = orch.db.local.read(|conn| Box::pin(async move {
        let mut rows = conn.query(
            "SELECT id,state FROM turn_end_check_attempts WHERE job_id='j-prod' ORDER BY created_at,id",
            (),
        ).await?;
        let mut found=Vec::new();
        while let Some(row)=rows.next().await? { found.push((row.text(0)?,row.text(1)?)); }
        Ok::<_,cairn_core_base::storage::DbError>(found)
    })).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&(owner.clone(), "claimed".to_string())));
    assert!(rows.contains(&(successor.clone(), "superseded".to_string())));
    let current =
        cairn_core::execution::checks_turn_end::current_turn_end_attempt(&orch.db.local, "j-prod")
            .await
            .unwrap()
            .unwrap();
    assert_eq!(current.id, owner);
    assert_eq!(current.state, "claimed");
}

#[tokio::test]
async fn startup_reconciliation_terminalizes_every_moving_attempt_with_named_reason() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);
    for state in ["requested", "claimed", "runtime_started", "submitted"] {
        let id = cairn_core::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
            .unwrap();
        cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
            &orch, "j-prod", &id, state, None,
        )
        .unwrap();
    }

    cairn_core::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(&orch).await;

    let rows = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state,reason FROM turn_end_check_attempts WHERE job_id='j-prod'",
                        (),
                    )
                    .await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    found.push((row.text(0)?, row.text(1)?));
                }
                Ok::<_, cairn_core_base::storage::DbError>(found)
            })
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows
        .iter()
        .all(|(state, reason)| state == "failed" && reason.contains("host restarted")));
}

async fn attempts(db: &LocalDb, job_id: &str) -> Vec<(String, String, Option<String>)> {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, state, reason FROM turn_end_check_attempts
                      WHERE job_id = ?1 ORDER BY created_at, rowid",
                    (job_id.as_str(),),
                )
                .await?;
            let mut found = Vec::new();
            while let Some(row) = rows.next().await? {
                found.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
            }
            Ok::<_, cairn_core_base::storage::DbError>(found)
        })
    })
    .await
    .unwrap()
}

async fn insert_shipping_builder(db: &LocalDb, job_id: &str) {
    db.execute_script(format!(
        "INSERT INTO jobs(id, execution_id, project_id, issue_id, status, uri_segment, node_name, branch, created_at, updated_at)
           VALUES('{job_id}','e-rev','p-rev','i-rev','complete','{job_id}','builder','b',1,1);
         INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES('t-{job_id}','s-{job_id}','{job_id}',1,'complete','initial',1,1);"
    ))
    .await
    .unwrap();
    attach_build_topology(db, job_id, NodeRole::Builder).await;
}

fn claimed_slot(
    orch: &Orchestrator,
    job_id: &str,
) -> (String, cairn_core::internal::orchestrator::TurnEndSlot) {
    let id =
        cairn_core::execution::checks_turn_end::request_turn_end_attempt(orch, job_id).unwrap();
    cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
        orch, job_id, &id, "claimed", None,
    )
    .unwrap();
    let slot = orch
        .try_begin_turn_end_checks(job_id, &id)
        .expect("the slot is free");
    (id, slot)
}

fn plan_at(head: &str) -> Arc<cairn_core::execution::checks_turn_end::WavePlan> {
    Arc::new(cairn_core::execution::checks_turn_end::WavePlan {
        changed_paths: None,
        base_lint: None,
        capture: None,
        governing_revision: None,
        head: head.to_string(),
        base: String::new(),
        tree_hash: String::new(),
        checks: Default::default(),
        applicable_names: Default::default(),
        whole_suite_hashes: Default::default(),
        input_hashes: Default::default(),
        expected_toolchain: String::new(),
        unsupported: Default::default(),
    })
}

#[tokio::test]
async fn a_claim_write_failure_leaves_the_slot_free_and_the_attempt_failed() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_shipping_builder(&db, "j-claim-fault").await;
    let orch = test_orchestrator(db);

    cairn_core::execution::checks_turn_end::transition_faults::fail("j-claim-fault", "claimed", 1);
    spawn_turn_end_checks(&orch, "j-claim-fault", None);

    assert!(
        !orch.turn_end_checks_in_flight("j-claim-fault"),
        "a claim that could not be recorded frees the slot"
    );
    let rows = attempts(&orch.db.local, "j-claim-fault").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].1, "failed", "{rows:?}");

    spawn_turn_end_checks(&orch, "j-claim-fault", None);
    assert!(
        wave_scheduled(&orch, "j-claim-fault"),
        "the next turn end claims the slot"
    );
}

#[tokio::test]
async fn a_panicking_wave_leaves_the_slot_free_and_the_attempt_failed() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);
    let (id, slot) = claimed_slot(&orch, "j-prod");

    let wave = cairn_common::task::spawn(async move {
        let _slot = slot;
        panic!("the wave panicked mid-flight");
    })
    .await;

    assert!(wave.is_err(), "the wave panicked");
    assert!(!orch.turn_end_checks_in_flight("j-prod"));
    let rows = attempts(&orch.db.local, "j-prod").await;
    let row = rows.iter().find(|row| row.0 == id).unwrap();
    assert_eq!(row.1, "failed");
}

#[tokio::test]
async fn an_abandoned_guard_never_overwrites_a_terminal_state() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);
    let (id, slot) = claimed_slot(&orch, "j-prod");
    cairn_core::execution::checks_turn_end::transition_turn_end_attempt(
        &orch,
        "j-prod",
        &id,
        "failed",
        Some("detached runtime construction failed"),
    )
    .unwrap();

    drop(slot);

    let rows = attempts(&orch.db.local, "j-prod").await;
    assert_eq!(
        rows[0].2.as_deref(),
        Some("detached runtime construction failed")
    );
    assert!(!orch.turn_end_checks_in_flight("j-prod"));
}

#[tokio::test]
async fn a_terminal_write_failure_still_releases_the_slot() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_shipping_builder(&db, "j-terminal-fault").await;
    let orch = test_orchestrator(db);
    let (id, slot) = claimed_slot(&orch, "j-terminal-fault");

    cairn_core::execution::checks_turn_end::transition_faults::fail(
        "j-terminal-fault",
        "completed",
        3,
    );
    slot.finish("completed", "check wave completed").await;

    assert!(!orch.turn_end_checks_in_flight("j-terminal-fault"));
    let rows = attempts(&orch.db.local, "j-terminal-fault").await;
    let row = rows.iter().find(|row| row.0 == id).unwrap();
    assert_eq!(row.1, "claimed", "the write never landed: {rows:?}");

    spawn_turn_end_checks(&orch, "j-terminal-fault", None);
    assert!(
        wave_scheduled(&orch, "j-terminal-fault"),
        "the next turn end claims the slot and becomes the current attempt"
    );
}

#[tokio::test]
async fn a_late_release_never_frees_a_newer_waves_slot() {
    let db = test_db().await;
    let orch = test_orchestrator(db);

    let old = orch.try_begin_turn_end_checks("j-prod", "a-old").unwrap();
    let old_wave = old.cancel().clone();
    drop(old);
    let newer = orch.try_begin_turn_end_checks("j-prod", "a-new").unwrap();

    assert!(!orch.end_turn_end_checks("j-prod", &old_wave));
    assert!(
        orch.turn_end_checks_in_flight("j-prod"),
        "the newer wave still holds its slot"
    );
    drop(newer);
    assert!(!orch.turn_end_checks_in_flight("j-prod"));
}

#[tokio::test]
async fn an_owed_successor_survives_a_resume_but_not_a_resolved_issue() {
    for gate in ["live turn", "resolved issue"] {
        let db = test_db().await;
        seed(&db, "initial").await;
        attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
        let orch = test_orchestrator(db);
        let (wave, slot) = claimed_slot(&orch, "j-prod");
        slot.cancel().set_runtime_status(&wave, plan_at("earlier"));
        spawn_turn_end_checks(&orch, "j-prod", None);

        match gate {
            "live turn" => set_prod_head_turn(&orch.db.local, "running", None).await,
            _ => orch
                .db
                .local
                .execute("UPDATE issues SET status='merged' WHERE id='i-rev'", ())
                .await
                .map(|_| ())
                .unwrap(),
        }
        slot.finish("completed", "check wave completed").await;

        let rows = attempts(&orch.db.local, "j-prod").await;
        assert_eq!(rows.len(), 3, "{gate}: {rows:?}");
        if gate == "live turn" {
            assert_ne!(rows[2].1, "skipped", "{gate}: {rows:?}");
        } else {
            assert_eq!(rows[2].1, "withdrawn", "{gate}: {rows:?}");
            assert!(!orch.turn_end_checks_in_flight("j-prod"), "{gate}");
        }
    }
}

#[tokio::test]
async fn a_recovery_edge_leaves_a_running_wave_alone() {
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);
    let (_wave, slot) = claimed_slot(&orch, "j-prod");

    assert!(!cairn_core::internal::orchestrator::lifecycle::review_push::spawn_review_wave_unless_in_flight(
        &orch, "j-prod"
    ));

    assert_eq!(
        attempts(&orch.db.local, "j-prod").await.len(),
        1,
        "a recovery edge records nothing against a held slot"
    );
    slot.finish("completed", "check wave completed").await;
    assert!(
        !wave_scheduled(&orch, "j-prod"),
        "nothing was owed, so nothing is armed"
    );
}

#[derive(Clone, Default)]
struct ChangeSink {
    events: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>,
}

impl cairn_core_base::services::EventEmitter for ChangeSink {
    fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push((event.to_string(), payload));
        Ok(())
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.emit(event, serde_json::Value::Null)
    }
}

#[tokio::test]
async fn every_move_of_a_review_waves_board_announces_a_check_change() {
    let db = test_db().await;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let sink = ChangeSink::default();
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_emitter(sink.clone())
            .build(),
    );
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(db), search_index)),
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let plan = cairn_core::execution::selection::CheckPlan {
        workspace_inputs_reusable: true,
        compile_evidence: false,
        name: "rust-tests".into(),
        applies: true,
        command: "true".into(),
        scope: cairn_core::execution::selection::CheckScope::Full,
        resource_class: cairn_core::config::project_settings::CheckResourceClass::Shared,
        verdict_environment_names: Vec::new(),
        verdict_platforms: Vec::new(),
        reuse_refusal: None,
        verdict_runtime: Vec::new(),
        verdict_executor_ids: None,
        config_error: None,
        memory_class: Default::default(),
        fixes: false,
    };
    let checks: std::collections::HashMap<
        String,
        cairn_core::config::project_settings::CheckCommand,
    > = serde_yaml::from_str(
        "{rust-tests: {command: 'true', policy: advisory}, api: {command: 'true', policy: gate}}",
    )
    .unwrap();
    let plans: Vec<_> = ["rust-tests", "api", "undeclared"]
        .into_iter()
        .map(|name| {
            let plan = cairn_core::execution::selection::CheckPlan {
                name: name.into(),
                ..plan.clone()
            };
            (plan, "input".to_string())
        })
        .collect();
    let gates = cairn_core::execution::checks_turn_end::GateLanes::of(&plans, &checks);
    assert_eq!(
        [&[][..], &[0], &[1], &[2], &[0, 1]].map(|recorded| gates.any_of(recorded)),
        [false, false, true, true, true],
        "a recorded group moves a gate by its members; a lane no contract declares counts as one"
    );
    let board =
        cairn_core::execution::checks_turn_end::review_wave_board(&orch, "j-prod", &plans, &gates);
    let check_changes = || {
        sink.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(event, payload)| {
                event == "db-change" && payload["table"] == "check_result_cache"
            })
            .map(|(_, payload)| {
                assert_eq!(payload["jobId"], "j-prod");
                payload["gatesMoved"].as_bool().unwrap()
            })
            .collect::<Vec<_>>()
    };

    board.transition(0, "running", None);
    assert_eq!(
        check_changes(),
        [true],
        "a wave's first frame has no announced standing to compare with"
    );
    board.transition(0, "finished", Some("finished in 2s (exit 0)".into()));
    assert_eq!(
        check_changes(),
        [true, false],
        "an advisory member finishing is announced, and moves no gate"
    );
    board.transition(1, "running", None);
    board.transition(0, "passed", None);
    board.transition(1, "passed", None);
    assert_eq!(check_changes(), [true, false, true, false, true]);
}

#[tokio::test]
async fn only_a_create_pr_artifact_hands_a_job_off() {
    let db = test_db().await;
    seed(&db, "initial").await;
    use cairn_core::internal::orchestrator::lifecycle::review_push::job_has_handed_off;
    assert!(!job_has_handed_off(&db, "j-prod").await.unwrap());
    insert_plan_chain(&db, 1, &[]).await;
    assert!(
        !job_has_handed_off(&db, "j-prod").await.unwrap(),
        "an unconfirmed plan is not a handoff"
    );
    insert_artifact(&db, "create-pr", 1).await;
    assert!(job_has_handed_off(&db, "j-prod").await.unwrap());
}

async fn watcher_fingerprint(orch: &Orchestrator) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            format!(
                "SELECT fingerprint FROM attention_pushes
                  WHERE recipient = 'j-watch' AND key = '{REVIEW_KEY}'
                  ORDER BY created_at DESC, rowid DESC LIMIT 1"
            ),
            (),
        )
        .await
        .unwrap()
}

async fn submit_head(
    orch: &Orchestrator,
    head: &str,
    carried_from: Option<String>,
) -> cairn_core_base::merge_requests::submission::SubmitOutcome {
    let head = head.to_string();
    orch.db
        .local
        .write(move |conn| {
            let (head, carried_from) = (head.clone(), carried_from.clone());
            Box::pin(async move {
                cairn_core_base::merge_requests::submission::submit_published_head_conn(
                    conn,
                    "j-prod",
                    &head,
                    &cairn_core_base::merge_requests::submission::Provenance {
                        carried_from,
                        ..Default::default()
                    },
                    chrono::Utc::now().timestamp_millis(),
                )
                .await
            })
        })
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gated_builder_is_announced_once_per_submission() {
    let orch = seed_pr_action_running().await;
    orch.db
        .local
        .execute_script(
            "UPDATE jobs SET submission_gate = 1, branch = 'b' WHERE id = 'j-prod';
             UPDATE artifacts SET written_at_commit = 'h1' WHERE id = 'a-rev';
             UPDATE merge_requests SET github_pr_number = 7 WHERE id = 'mr-rev';",
        )
        .await
        .unwrap();

    run_review_push(&orch).await;
    run_pr_open(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "an open PR with no submission is not reviewable"
    );

    cairn_core::execution::actions::complete_action_run(
        &orch,
        "ar-pr",
        &pr_node(),
        Some(
            serde_json::json!({"pr_url": "https://github.com/o/r/pull/7", "published_head": "h1"}),
        ),
    )
    .await
    .unwrap();
    let first = cairn_db::storage::pr_submissions::current_for_job(&orch.db.local, "j-prod")
        .await
        .unwrap()
        .expect("the PR step submitted the head it published");
    assert_eq!(first.head.head_oid, "h1");
    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
    assert_eq!(watcher_fingerprint(&orch).await, Some(first.fingerprint()));

    orch.db
        .local
        .execute(
            "UPDATE merge_requests SET head_sha = 'h2' WHERE id = 'mr-rev'",
            (),
        )
        .await
        .unwrap();
    run_review_push(&orch).await;
    assert_eq!(watcher_fingerprint(&orch).await, Some(first.fingerprint()));

    orch.db
        .local
        .execute(
            "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed,
                created_at, updated_at, written_at_commit)
             VALUES('a-rev-2','j-prod','create-pr',1,'{}',2,'create-pr',1,2,2,'h2')",
            (),
        )
        .await
        .unwrap();
    let second = submit_head(&orch, "h2", None).await;
    let second = second.recorded().expect("H2 is submitted").clone();
    run_review_push(&orch).await;
    assert_eq!(watcher_fingerprint(&orch).await, Some(second.fingerprint()));

    let carried = submit_head(&orch, "h2-carried", Some(second.head.submission_id.clone())).await;
    assert_eq!(carried.recorded().map(|s| s.head.generation), Some(3));
    run_review_push(&orch).await;
    assert_eq!(
        watcher_fingerprint(&orch).await,
        Some(second.fingerprint()),
        "a carry announces under the submission it carried"
    );

    let again = submit_head(&orch, "h2-carried", None).await;
    assert!(again.recorded().is_none(), "{again:?}");
}

async fn rearm_candidates(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(rearm_candidate_jobs_sql(), (), |row| row.text(0))
        .await
        .unwrap()
}

#[tokio::test]
async fn a_resting_delivery_builder_is_rearmed_every_boot_without_a_duplicate_review() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    insert_artifact(&db, "create-pr", 1).await;
    db.execute_script(
        "UPDATE jobs SET status = 'idle', delivery_lifecycle = 1, submission_gate = 1,
                         current_turn_id = 't-prod'
          WHERE id = 'j-prod';
         UPDATE artifacts SET written_at_commit = 'h1' WHERE id = 'a-rev';
         UPDATE merge_requests SET github_pr_number = 7, head_sha = 'h1' WHERE id = 'mr-rev';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let submitted = submit_head(&orch, "h1", None).await;
    let submitted = submitted
        .recorded()
        .expect("the open PR's head is submitted")
        .clone();
    let review_rows = || async {
        orch.db
            .local
            .query_one(
                format!(
                    "SELECT COUNT(*) FROM attention_pushes
                      WHERE recipient = 'j-watch' AND key = '{REVIEW_KEY}'"
                ),
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap()
    };

    assert!(rearm_candidates(&orch)
        .await
        .contains(&"j-prod".to_string()));
    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    let first: Vec<Push> = pending(&orch, "j-watch")
        .await
        .into_iter()
        .filter(|push| push.key == REVIEW_KEY)
        .collect();
    assert_eq!(first.len(), 1, "the first boot re-derives the review wake");
    assert_eq!(first[0].wake, Wake::Wake);
    assert_eq!(
        watcher_fingerprint(&orch).await,
        Some(submitted.fingerprint())
    );
    assert!(pending(&orch, "j-prod")
        .await
        .iter()
        .all(|push| push.key != REVIEW_KEY));
    stamp_delivered(&orch.db.local, &[first[0].id.clone()], "ev-boot-1")
        .await
        .unwrap();

    assert!(
        rearm_candidates(&orch)
            .await
            .contains(&"j-prod".to_string()),
        "the resting builder is a candidate on every boot"
    );
    cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup(&orch).await;
    assert!(pending(&orch, "j-watch")
        .await
        .iter()
        .all(|push| push.key != REVIEW_KEY));
    assert_eq!(
        review_rows().await,
        1,
        "a second boot pushes no duplicate review"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text("SELECT status FROM jobs WHERE id = 'j-prod'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("idle")
    );
}
