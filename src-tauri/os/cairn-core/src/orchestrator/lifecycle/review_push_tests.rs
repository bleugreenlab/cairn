use super::review_push::{
    bounded_rearm_candidates, rearm_candidate_jobs_sql, rearm_one_bounded_failed_review,
    resolve_producing_job_sql, review_artifact_ref_sql, spawn_turn_end_checks,
    BOUNDED_REARM_CANDIDATES_SQL, DORMANT_INFRA_RETRY_COOLDOWN_SECONDS, REPLAY_PREDECESSOR_SQL,
};
use super::{
    create_review_push_for_pr_open, evaluate_review_readiness, record_bounded_rearm_lookup_failure,
};
use crate::db::DbState;
use crate::orchestrator::attention_push::{
    latest_push_fingerprint, list_pending, stamp_delivered, Push, Wake,
};
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use crate::services::testing::TestServicesBuilder;
use crate::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::Value;
use std::sync::Arc;

const ISSUE_URI: &str = "cairn://p/prj/7";
const BUILD_YAML: &str = include_str!("../../../../../packs/core/recipes/build.yaml");
const REVIEW_KEY: &str = "review:cairn://p/prj/7";

async fn test_db() -> LocalDb {
    crate::storage::migrated_test_db("review-push.db").await
}

#[tokio::test]
async fn later_requester_that_wins_single_flight_becomes_the_durable_current_owner() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);

    let first = crate::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
        .expect("persist first requester");
    let winner = crate::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
        .expect("persist concurrent requester");

    crate::execution::checks_turn_end::transition_turn_end_attempt(
        &orch, "j-prod", &winner, "claimed", None,
    )
    .expect("the later requester wins single-flight");
    crate::execution::checks_turn_end::transition_turn_end_attempt(
        &orch,
        "j-prod",
        &first,
        "superseded",
        Some("another turn-end check attempt won the slot"),
    )
    .expect("terminalize the losing requester");

    let current =
        crate::execution::checks_turn_end::current_turn_end_attempt(&orch.db.local, "j-prod")
            .await
            .unwrap()
            .unwrap();
    assert_eq!(current.id, winner);
    assert_eq!(current.state, "claimed");
}

fn waited_on_lanes(
    lanes: &[(&str, crate::execution::checks_status::NodeCheckState, &str)],
) -> crate::execution::checks_settlement::ChecksSnapshot {
    let statuses: Vec<_> = lanes
        .iter()
        .map(
            |(name, state, when)| crate::execution::checks_status::NodeCheckStatus {
                observation_id: None,
                citation: None,
                job_id: "j-prod".to_string(),
                request_id: None,
                name: name.to_string(),
                state: *state,
                policy: "advisory".to_string(),
                when: when.to_string(),
                cached: None,
                duration_ms: None,
                ran_at: None,
                passed: None,
                failed: None,
                skipped: None,
                deferred: None,
                parser: None,
                complete: None,
                selection: None,
                suite_failures: None,
                failure_names: Vec::new(),
                output_tail: None,
                failure_kind: None,
                suppressed_after: None,
                executor: None,
                verified_on: None,
                notice: None,
                declared_unverified: None,
                progress: None,
                base_attribution: None,
                evidence: None,
                plan_audit_note: None,
            },
        )
        .collect();
    let settlement = crate::execution::checks_settlement::classify(
        &statuses,
        crate::messages::delivery::HeadTurn::Idle,
        false,
    );
    crate::execution::checks_settlement::ChecksSnapshot {
        statuses,
        settlement,
        terminal_reason: None,
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    }
}

/// The cairn/4872 shape, closed lazily. A base advance rebased a dormant PR
/// owner's branch and armed nothing, leaving review lanes with no verdict for
/// the new head. The moment someone waits on those lanes, a wave is armed.
#[tokio::test]
async fn waiting_on_a_dormant_pr_owners_verdictless_review_lanes_arms_its_wave() {
    use crate::execution::checks_status::NodeCheckState;
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);

    let snapshot = waited_on_lanes(&[
        ("rust-tests", NodeCheckState::Passed, "review"),
        ("rust-lint", NodeCheckState::Pending, "review"),
    ]);
    assert!(crate::execution::checks_settlement::arm_wave_for_waiter(
        &orch, "j-prod", &snapshot
    ));
    assert!(
        wave_scheduled(&orch, "j-prod"),
        "the waiter's arrival arms the dormant owner's wave"
    );
}

/// A verdictless write lane is not something a review wave can answer, so
/// waiting on it arms nothing (cairn/4876 owns why it is verdictless).
#[tokio::test]
async fn waiting_on_a_verdictless_write_lane_arms_nothing() {
    use crate::execution::checks_status::NodeCheckState;
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);

    let snapshot = waited_on_lanes(&[
        ("rust-tests", NodeCheckState::Passed, "review"),
        ("rust-fmt", NodeCheckState::Pending, "write"),
    ]);
    assert!(!crate::execution::checks_settlement::arm_wave_for_waiter(
        &orch, "j-prod", &snapshot
    ));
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
                Ok::<_, crate::storage::DbError>((row.text(0)?, row.text(1)?, row.i64(2)?))
            })
        })
        .await
        .unwrap();
    assert_eq!(row.0, "infrastructure");
    assert!(row.1.contains("object database unavailable"), "{}", row.1);
    assert_eq!(row.2, 2);
}

/// `check_result_cache` holds two row families, and the wave-preparation repaint
/// must only ever touch one of them. The other is the hot projection of an
/// immutable observation: painting `infrastructure` over a green would leave the
/// row contradicting the very observation it names, and would strip that green of
/// reuse, because the reusable lookup requires a null `failure_kind`.
#[tokio::test]
async fn bounded_rearm_lookup_failure_leaves_a_recorded_verdict_alone() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_failed_check(&db, "capacity", 1).await;
    // A genuine green for a DIFFERENT check on the same job: a real immutable
    // observation, plus the hot row that projects it. This is the exact shape the
    // repaint must not touch — the row names the observation, so contradicting it
    // would make the cache disagree with the evidence it points at.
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
                Ok::<_, crate::storage::DbError>(out)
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
            // `ran_at` is Unix MILLISECONDS; ten minutes back is past the cooldown.
            "UPDATE check_result_cache SET infra_failure_streak=?1, ran_at=(unixepoch()-600)*1000",
            (crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,),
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
        crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,
        "cooling is not a fact: no counter is released without one (cairn/5357)"
    );

    orch.db
        .local
        .execute(
            "UPDATE check_result_cache SET infra_failure_streak=?1, ran_at=unixepoch()*1000",
            (crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,),
        )
        .await
        .unwrap();
    assert!(
        bounded_rearm_candidates(&orch.db).await.unwrap().is_empty(),
        "the attempt bound remains a hot-loop circuit breaker during the cooldown"
    );
}

/// The bounded re-arm sweep re-reads its candidate set every 30 seconds, so what
/// that read costs has to follow the number of CANDIDATES. It used to follow the
/// check HISTORY: the statement drove off `check_result_cache`, and on a
/// production runner with ~34k cached results it spent 17 seconds of every
/// 30-second tick -- one full core, permanently -- to return single digits
/// (CAIRN-4196).
///
/// The plan is what pins this, because the regression is invisible to every
/// cheaper seam: the old shape was also one statement, in one read transaction,
/// returning exactly these rows. Only its plan said that finding a handful of
/// dormant reviews meant walking every check ever recorded.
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

/// Narrowing to live work does NOT exclude a long-lived unresolved issue's own
/// history, and `check_result_cache` keeps a row per input hash per check
/// forever, so one busy job accumulates without bound. That is the case where an
/// anti-join would have stayed quadratic after the live-work drive: 400 rows
/// here would have meant re-reading them once per row.
///
/// What this test holds is the RESULT at that scale -- only the current row of
/// each check survives, none of the 396 behind them. The cost shape is held by
/// the single-read assertion in the plan test above; a runtime bound would only
/// have been a flake.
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

/// Each pair removes exactly one reason the seeded job is a candidate, then puts
/// it back. The issue-status arm is the one CAIRN-4196 MOVED -- it became the
/// driving CTE rather than an outer predicate -- so what it excludes is the part
/// of that change a plan assertion cannot speak to.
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
            Ok::<_, crate::storage::DbError>(plan)
        })
    })
    .await
    .unwrap()
}

/// Every reviewable-output statement must cost the JOB's artifacts, never the
/// workspace's.
///
/// The plan is the only seam where that difference is visible: the regression
/// returned the right job from one statement, while the planner, keeping no
/// statistics, drove each job's probe from `idx_artifacts_type` and fetched
/// every create-pr and plan row ever written, overflow pages included. That was
/// 90 s p50 for one evaluation of a 119-job issue on the 11-02 production clone
/// (cairn/5643), the same trap cairn/4207 pinned in the attention-push resolver.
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
        // `updated_at` is selected and not covered, so the chain heads that
        // pass the predicate fetch their row; the walk itself stays on the index.
        (
            "review_artifact_ref",
            review_artifact_ref_sql(),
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

    // The review identity walks a branch's replays one accepted install at a
    // time; the journal is never pruned, so each step must seek, not scan.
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

/// A capacity-refused dormant lane waits for room, never for a timer.
#[test]
fn a_capacity_refused_lane_is_due_only_once_room_appears() {
    use super::review_push::capacity_relief_is_due;
    use crate::fleet::occupancy::{MachineOccupancy, OccupancyForecast};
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

/// cairn/5357 comment 1. A restart re-spawns a wave only where one is owed: a
/// wave the restart interrupted, whether the next boot's reconciliation failed
/// it or it settled itself during the stop with lanes the stop cancelled. A
/// wave still moving in this process (hung or slow, cairn/4690's case) is not
/// re-spawned, and no counter is reset.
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
            crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,
        )
        .await;
        let orch = test_orchestrator(db);
        if prepared {
            // Stop between the two halves: there is neither a live slot nor
            // any review artifact that would make this job a candidate.
            super::common::settle_turn_outcome(
                &orch,
                "t-prod",
                crate::models::TurnState::Complete,
                None,
                super::common::FailureOwner::Operator,
            )
            .unwrap();
        } else {
            let attempt =
                crate::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
                    .unwrap();
            crate::execution::checks_turn_end::transition_turn_end_attempt(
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
                crate::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(&orch)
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
                            crate::execution::checks_turn_end::RUNNER_STOP_CANCELLED_REASON
                        ),),
                    )
                    .await
                    .unwrap();
            }
        }

        assert_eq!(
            super::rearm_review_checks_on_startup(&orch).await,
            expected,
            "{cut:?}, prepared={prepared}: a wave is owed only to an attempt the restart cut off"
        );
        assert_eq!(wave_scheduled(&orch, "j-prod"), interrupted);
        assert_eq!(
            streak(&orch).await,
            crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,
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

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        crate::resource_support::testing::port(),
    )
    .build()
}

/// Producing builder node `j-prod` (issue `i-rev` / `cairn://p/prj/7`, exec
/// seq 1) whose just-ended turn carries `start_reason`, a watcher job
/// `j-watch` on its parent issue, and active subscriptions for BOTH so the producing
/// node's self-exclusion is exercised. The watcher is mid-turn, so a push queues
/// for that turn instead of resuming it: these tests read what the watcher is
/// owed, and a resume would take delivery of it.
async fn seed(db: &LocalDb, start_reason: &str) {
    db.execute_script(format!(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p-rev','w','Project','prj','/tmp/repo',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('i-rev','p-rev',7,'Rev','active','active','none',1,1),
                    ('i-watch-parent','p-rev',5,'Parent','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('e-rev','r','i-rev','p-rev','running',1,1);
            INSERT INTO jobs(id, execution_id, project_id, issue_id, status, uri_segment, node_name, branch, created_at, updated_at)
              VALUES('j-prod','e-rev','p-rev','i-rev','complete','builder','builder','b',1,1);
            INSERT INTO jobs(id, project_id, issue_id, status, node_name, current_session_id, created_at, updated_at)
              VALUES('j-watch','p-rev','i-watch-parent','running','watcher','s-watch',1,1);
            INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
              VALUES('s-watch','j-watch','claude','claude-watch','open',1,1,1);
            INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
              VALUES('t-watch','s-watch','j-watch',1,'running','initial',1,1);
            UPDATE jobs SET current_turn_id='t-watch' WHERE id='j-watch';
            UPDATE issues SET parent_issue_id='i-watch-parent', parent_job_id='j-watch' WHERE id='i-rev';
            INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
              VALUES('r-prod','p-rev','j-prod','i-rev',1,1);
            INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
              VALUES('t-prod','s-prod','j-prod',1,'complete','{start_reason}',1,1);
            INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at, one_shot)
              VALUES('sub-watch','j-watch','issue','{ISSUE_URI}','active','agent',1,1,0);
            INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at, one_shot)
              VALUES('sub-prod','j-prod','issue','{ISSUE_URI}','active','agent',1,1,0);
            "
        ))
        .await
        .unwrap();
}

pub(super) enum NodeRole {
    Builder,
    Planner,
    Review,
}

/// Give execution `e-rev` the bundled Build snapshot and bind `job_id` to
/// one of its nodes. Only the turn-end-cadence tests need it: a live DAG makes
/// the issue non-quiescent (its other nodes have no jobs in this fixture), which
/// is the correct answer for a real execution but not what the review-push
/// tests around it are modelling.
pub(super) async fn attach_build_topology(db: &LocalDb, job_id: &str, role: NodeRole) {
    let recipe = crate::models::RecipeFile::from_yaml(BUILD_YAML)
        .expect("bundled build recipe parses")
        .into_recipe(Some("default".to_string()), None);
    // `into_recipe` reassigns node ids, so nodes are keyed by agent config.
    let node_id = |agent: &str| {
        recipe
            .nodes
            .iter()
            .find(|node| {
                node.agent_config
                    .as_ref()
                    .and_then(|c| c.agent_config_id.as_deref())
                    == Some(agent)
            })
            .unwrap_or_else(|| panic!("build has an agent node for '{agent}'"))
            .id
            .clone()
    };
    let node_id = match role {
        NodeRole::Builder => node_id("build"),
        NodeRole::Planner => node_id("planner"),
        NodeRole::Review => node_id("pr-review"),
    };
    let snapshot = crate::models::ExecutionSnapshot::new(
        crate::models::RecipeSnapshot {
            id: recipe.id.clone(),
            name: recipe.name.clone(),
            description: recipe.description.clone(),
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        std::collections::HashMap::new(),
        std::collections::HashMap::new(),
        crate::models::TriggerContext {
            issue_id: Some("i-rev".to_string()),
            project_id: "p-rev".to_string(),
            trigger_type: crate::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    let snapshot_json = snapshot.to_json().expect("snapshot serializes");
    let job_id = job_id.to_string();
    db.write(move |conn| {
        let snapshot_json = snapshot_json.clone();
        let node_id = node_id.clone();
        let job_id = job_id.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE executions SET snapshot = ?1 WHERE id = (SELECT execution_id FROM jobs WHERE id = ?2)",
                (snapshot_json.as_str(), job_id.as_str()),
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET recipe_node_id = ?1 WHERE id = ?2",
                (node_id.as_str(), job_id.as_str()),
            )
            .await?;
            Ok::<_, crate::storage::DbError>(())
        })
    })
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

/// A `plan` chain on `j-prod` with versions `1..=latest`, every version
/// unconfirmed except those in `confirmed`. Version `v` carries
/// `updated_at = v * 10` so a fingerprint names the version it came from.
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

async fn pending(orch: &Orchestrator, recipient: &str) -> Vec<Push> {
    list_pending(&orch.db.local, recipient).await.unwrap()
}

async fn run_review_push(orch: &Orchestrator) {
    // Both trigger edges now run through the single readiness evaluator; this
    // helper models any semantic or recovery re-evaluation edge.
    evaluate_review_readiness(orch, "i-rev").await;
}

async fn run_pr_open(orch: &Orchestrator) {
    // The PR-open edge now defers to the same readiness evaluator; the source
    // branch is retained only for the caller's signature/logging.
    create_review_push_for_pr_open(orch, "i-rev", "b").await;
}

#[tokio::test]
async fn resolved_issue_artifact_rewrite_cannot_mint_a_review() {
    for resolution in [
        crate::transitions::Resolution::Merged,
        crate::transitions::Resolution::Closed,
    ] {
        let db = test_db().await;
        seed(&db, "initial").await;
        insert_artifact(&db, "create-pr", 1).await;
        let orch = test_orchestrator(db);
        let db = &orch.db.local;
        run_review_push(&orch).await;
        assert_eq!(pending(&orch, "j-watch").await.len(), 1);

        crate::issues::crud::resolve(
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

        crate::issues::crud::unresolve(db, orch.services.clock.as_ref(), "i-rev")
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
    // The create-pr idle: the PR is not open yet, but the unconfirmed
    // artifact is observable -> the second predicate arm fires.
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "create-pr", 0).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;

    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(watcher.len(), 1);
    assert_eq!(watcher[0].key, REVIEW_KEY);
    assert!(watcher[0].content_ref.contains("/builder/"));
    // The producing node is never a recipient of its own review.
    assert!(pending(&orch, "j-prod").await.is_empty());
}

#[tokio::test]
async fn work_idle_without_reviewable_output_no_push() {
    // A work turn with neither an open PR nor a create-pr/unconfirmed-plan
    // artifact -> nothing reviewable.
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_artifact(&db, "plan", 1).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;

    assert!(pending(&orch, "j-watch").await.is_empty());
}

/// A plan that went through several versions and then had its latest confirmed
/// is resolved output: the superseded versions keep `confirmed = 0` by
/// construction, but they are history, not something awaiting review. Every
/// later trigger edge must leave the watcher alone.
#[tokio::test]
async fn a_confirmed_plans_superseded_versions_are_not_reviewable() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_plan_chain(&db, 5, &[5]).await;
    let orch = test_orchestrator(db);

    assert_eq!(
        super::review_push::review_artifact_ref(&orch.db.local, "prj", 7, "j-prod")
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

    super::rearm_review_checks_on_startup(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "the startup re-arm does not treat a confirmed plan as reviewable output"
    );
}

/// The same chain with its latest version still awaiting confirmation is
/// reviewable, and it is that latest version — not any older one — that the
/// watcher is pointed at and fingerprinted by.
#[tokio::test]
async fn an_unconfirmed_latest_plan_version_is_the_reviewable_ref() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_plan_chain(&db, 5, &[]).await;
    let orch = test_orchestrator(db);

    let super::review_push::ReviewableRef {
        content_ref,
        fingerprint,
        ..
    } = super::review_push::review_artifact_ref(&orch.db.local, "prj", 7, "j-prod")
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

/// A node has handed off once its reviewable output is a `create-pr`; a plan
/// awaiting review is reviewable but is not a handoff of a branch.
#[tokio::test]
async fn only_a_create_pr_artifact_hands_a_job_off() {
    let db = test_db().await;
    seed(&db, "initial").await;
    use super::review_push::job_has_handed_off;
    assert!(!job_has_handed_off(&db, "j-prod").await.unwrap());
    insert_plan_chain(&db, 1, &[]).await;
    assert!(
        !job_has_handed_off(&db, "j-prod").await.unwrap(),
        "an unconfirmed plan is not a handoff"
    );
    insert_artifact(&db, "create-pr", 1).await;
    assert!(job_has_handed_off(&db, "j-prod").await.unwrap());
}

/// Who edits the child's plan: the parent coordinator's run, the builder's own
/// run, or the desktop operator, whose request carries no run.
enum PlanEditor {
    Parent,
    Builder,
    Operator,
}

/// The review fixture with a parent: issue `i-rev` hangs from coordinator
/// `j-coord` (on its own issue, with run `r-coord`) through the parent edge,
/// `j-watch` subscribes to it as a second watcher, and builder `j-prod` holds
/// an unconfirmed plan that both have already been told about and read.
async fn seed_reviewed_plan() -> Orchestrator {
    let orch = seed_plan_under_parent().await;
    run_review_push(&orch).await;
    for recipient in ["j-coord", "j-watch"] {
        let told = pending(&orch, recipient).await;
        assert_eq!(told.len(), 1, "{recipient} is told of the builder's plan");
        stamp_delivered(&orch.db.local, &[told[0].id.clone()], "ev-read")
            .await
            .unwrap();
    }
    orch
}

/// [`seed_reviewed_plan`] before any review of the plan exists.
async fn seed_plan_under_parent() -> Orchestrator {
    let db = test_db().await;
    seed(&db, "initial").await;
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES('i-parent','p-rev',6,'Parent','active','active','none',1,1);
         INSERT INTO jobs(id, project_id, issue_id, status, uri_segment, node_name,
                          current_session_id, created_at, updated_at)
           VALUES('j-coord','p-rev','i-parent','running','coordinator','coordinator',
                  's-coord',1,1);
         INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES('s-coord','j-coord','claude','claude-coord','open',1,1,1);
         INSERT INTO runs(id, project_id, job_id, issue_id, session_id, created_at, updated_at)
           VALUES('r-coord','p-rev','j-coord','i-parent','s-coord',1,1);
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES('t-coord','s-coord','r-coord','j-coord',1,'running','initial',1,1);
         UPDATE jobs SET current_turn_id = 't-coord' WHERE id = 'j-coord';
         UPDATE issues SET parent_issue_id = 'i-parent', parent_job_id = 'j-coord' WHERE id = 'i-rev';
         INSERT INTO artifacts
           (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed,
            created_at, updated_at, written_by_job_id)
           VALUES('a-plan-1','j-prod','plan',1,'{\"title\":\"Plan\",\"content\":\"Do it.\"}',1,
                  'plan',0,10,10,'j-prod');",
    )
    .await
    .unwrap();
    test_orchestrator(db)
}

/// Patch the plan through the artifact write door as `editor`. The caller runs
/// the readiness edge, so two edits can land before any push for the first.
async fn edit_plan_as(orch: &Orchestrator, editor: PlanEditor) {
    let run_id = match editor {
        PlanEditor::Parent => Some("r-coord".to_string()),
        PlanEditor::Builder => Some("r-prod".to_string()),
        PlanEditor::Operator => None,
    };
    let request = crate::mcp::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().to_string(),
        run_id,
        tool: "write".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    crate::mcp::handlers::comments_artifacts::write_artifact_change(
        orch,
        &request,
        "prj",
        7,
        1,
        "builder",
        None,
        Some("plan"),
        &serde_json::json!({"content": "Do it, and keep the merge gated on the base."}),
        true,
        false,
        None,
    )
    .await
    .expect("the plan patch is stored");
}

async fn plan_head_writer(db: &LocalDb) -> Option<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT written_by_job_id FROM artifacts
                      WHERE job_id = 'j-prod' AND output_name = 'plan'
                      ORDER BY version DESC LIMIT 1",
                    (),
                )
                .await?;
            rows.next().await?.unwrap().opt_text(0)
        })
    })
    .await
    .unwrap()
}

/// A reviewer that writes into its child's artifact made the new reviewable
/// state, so it is not woken with "ready for review" about its own edit. Every
/// other watcher still is.
#[tokio::test]
async fn the_parent_that_edits_its_childs_artifact_is_not_told_of_its_own_edit() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Parent).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await.as_deref(),
        Some("j-coord"),
        "the version records the job whose run wrote it"
    );
    assert!(
        pending(&orch, "j-coord").await.is_empty(),
        "the editing parent gets no review push for its own edit"
    );
    let watcher = pending(&orch, "j-watch").await;
    assert_eq!(watcher.len(), 1, "the other watcher is told of the edit");
    assert!(watcher[0].wake.wakes_idle());
    assert_eq!(watcher[0].content_ref, "cairn://p/prj/7/1/builder/plan");
}

/// The builder revising its own artifact is the case the review push exists
/// for: the parent is woken as it always was.
#[tokio::test]
async fn the_builder_revising_its_own_artifact_still_wakes_the_parent() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Builder).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await.as_deref(),
        Some("j-prod")
    );
    for recipient in ["j-coord", "j-watch"] {
        assert_eq!(
            pending(&orch, recipient).await.len(),
            1,
            "{recipient} is woken for the builder's revision"
        );
    }
    assert!(pending(&orch, "j-prod").await.is_empty());
}

/// The builder revises its plan and, before any push for that revision exists,
/// the parent patches one sentence. The head is the parent's, but the change
/// since the parent was last told is not all its own: it has not been shown
/// the builder's revision, so it is woken (to read the head, which holds both).
#[tokio::test]
async fn a_parent_edit_over_an_unseen_builder_revision_still_wakes_the_parent() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Builder).await;
    edit_plan_as(&orch, PlanEditor::Parent).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await.as_deref(),
        Some("j-coord")
    );
    let parent = pending(&orch, "j-coord").await;
    assert_eq!(
        parent.len(),
        1,
        "the parent hears of the builder's revision it never saw"
    );
    assert_eq!(parent[0].content_ref, "cairn://p/prj/7/1/builder/plan");
    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
}

/// The operator editing from the desktop is a different principal from the
/// parent, even when the edit is made on its behalf: the parent did not make
/// the change and must hear of it.
#[tokio::test]
async fn an_operator_edit_from_the_desktop_still_wakes_the_parent() {
    let orch = seed_reviewed_plan().await;

    edit_plan_as(&orch, PlanEditor::Operator).await;
    run_review_push(&orch).await;

    assert_eq!(
        plan_head_writer(&orch.db.local).await,
        None,
        "a write with no agent run records no writer"
    );
    for recipient in ["j-coord", "j-watch"] {
        assert_eq!(
            pending(&orch, recipient).await.len(),
            1,
            "{recipient} is woken for the operator's edit"
        );
    }
}

const PLAN_URI: &str = "cairn://p/prj/7/1/builder/plan";

/// The builder's turn that makes the change: started at 100, ended at 300.
async fn builder_turn(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(
            "INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason,
                               created_at, started_at, ended_at, updated_at)
               VALUES('t-prod-2','s-prod','j-prod',2,'complete','initial',100,100,300,300);",
        )
        .await
        .unwrap();
}

/// The builder's run sends the parent a steer direct at `at`, written as the
/// send path writes it: the message, its recipient row, and the waking
/// `direct:` push. Returns the push key.
async fn builder_messages_parent(orch: &Orchestrator, id: &str, at: i64) -> String {
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO messages(id, channel_type, sender_run_id, sender_name, content,
                                  created_at, urgency, wake_cause)
               VALUES('{id}','direct','r-prod','cairn://p/prj/7/1/builder',
                      'Revised the plan as asked; the PR body says what changed.',
                      {at},'steer','addressed');
             INSERT INTO message_recipients(message_id, position, recipient_job_id, created_at, wake)
               VALUES('{id}',0,'j-coord',{at},'wake');"
        ))
        .await
        .unwrap();
    let key = crate::orchestrator::attention_push::direct_push_key(id, None);
    crate::orchestrator::attention_push::push(
        &orch.db.local,
        "j-coord",
        "cairn://p/prj/7/1/builder",
        Wake::Wake,
        crate::orchestrator::attention_push::Boundary::Event,
        &key,
    )
    .await
    .unwrap();
    key
}

async fn waking_keys(orch: &Orchestrator, recipient: &str) -> Vec<String> {
    crate::orchestrator::attention_push::pending_waking_keys(&orch.db.local, recipient)
        .await
        .unwrap()
}

/// A builder that messages its parent and revises its handed-off artifact in
/// one turn wakes the parent once, in either order: the review rides along
/// with the message, and the one delivery names the artifact. A watcher the
/// builder did not message is still woken.
#[tokio::test]
async fn an_update_messaged_in_the_same_turn_rides_along_with_the_message() {
    for message_first in [true, false] {
        let orch = seed_reviewed_plan().await;
        builder_turn(&orch).await;
        let direct = if message_first {
            let key = builder_messages_parent(&orch, "m-turn", 200).await;
            edit_plan_as(&orch, PlanEditor::Builder).await;
            key
        } else {
            edit_plan_as(&orch, PlanEditor::Builder).await;
            builder_messages_parent(&orch, "m-turn", 200).await
        };
        run_review_push(&orch).await;

        assert_eq!(
            waking_keys(&orch, "j-coord").await,
            vec![direct],
            "the message is the parent's only wake (message first: {message_first})"
        );
        let delivery = pending(&orch, "j-coord").await;
        let review = delivery
            .iter()
            .find(|push| push.key == REVIEW_KEY)
            .expect("the update is still delivered to the parent");
        assert_eq!(review.wake, Wake::Passive);
        assert_eq!(
            review.content_ref, PLAN_URI,
            "the delivery that carries the message names the updated artifact"
        );
        assert_eq!(
            delivery.len(),
            2,
            "the message and the update, nothing else"
        );

        let watcher = pending(&orch, "j-watch").await;
        assert_eq!(watcher.len(), 1);
        assert_eq!(
            watcher[0].wake,
            Wake::Wake,
            "an unmessaged watcher is woken"
        );
    }
}

/// A builder that silently changes its PR is what a reviewer most needs to
/// hear about: with no message in the turn that made the change (including
/// one sent in an earlier turn), the parent is woken once.
#[tokio::test]
async fn an_update_without_a_message_in_its_turn_wakes_the_parent_once() {
    let orch = seed_reviewed_plan().await;
    let earlier = builder_messages_parent(&orch, "m-earlier", 50).await;
    stamp_delivered(
        &orch.db.local,
        &[pending(&orch, "j-coord").await[0].id.clone()],
        "ev-earlier",
    )
    .await
    .unwrap();
    builder_turn(&orch).await;
    edit_plan_as(&orch, PlanEditor::Builder).await;
    run_review_push(&orch).await;

    assert!(!waking_keys(&orch, "j-coord").await.contains(&earlier));
    assert_eq!(waking_keys(&orch, "j-coord").await, vec![REVIEW_KEY]);
    let parent = pending(&orch, "j-coord").await;
    assert_eq!(parent.len(), 1);
    assert_eq!(parent[0].content_ref, PLAN_URI);
}

/// The first handoff always wakes its reviewer, even when the builder also
/// messaged it in the same turn: the parent holds a waking review.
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

/// The parent has already started the turn the message woke (the message is
/// delivered) when the builder's update lands: the update waits for the
/// parent's next tool boundary or resume and does not start a turn of its own.
#[tokio::test]
async fn an_update_landing_mid_turn_on_the_message_starts_no_second_turn() {
    let orch = seed_reviewed_plan().await;
    builder_turn(&orch).await;
    builder_messages_parent(&orch, "m-turn", 200).await;
    let message = pending(&orch, "j-coord").await;
    stamp_delivered(&orch.db.local, &[message[0].id.clone()], "ev-parent-turn")
        .await
        .unwrap();
    edit_plan_as(&orch, PlanEditor::Builder).await;
    run_review_push(&orch).await;

    assert!(
        waking_keys(&orch, "j-coord").await.is_empty(),
        "nothing pending wakes the parent again"
    );
    let parent = pending(&orch, "j-coord").await;
    assert_eq!(parent.len(), 1, "the update is still owed to the parent");
    assert_eq!(parent[0].key, REVIEW_KEY);
    assert_eq!(parent[0].wake, Wake::Passive);
}

/// The cairn/4841 sequence end to end: the watcher is woken for the pending
/// plan, takes delivery, confirms it, and a later edge (the builder's idle) must
/// not re-wake it with "ready for review" for the plan it already confirmed.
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
    // Two work-turn idles with the SAME reviewable state and no delivery in
    // between yield one undelivered review row: the first creates it, the
    // second is skipped by the change-trigger (CAIRN-1889) because the
    // undelivered push already carries the same fingerprint.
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
    // One review fires (fp=A); after it is delivered, a second work-turn idle
    // with the SAME reviewable state must NOT re-create a review push.
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_open_pr(&db).await;
    let orch = test_orchestrator(db);

    run_review_push(&orch).await;
    let first = pending(&orch, "j-watch").await;
    assert_eq!(first.len(), 1);

    // Deliver the first push: it leaves the supersede partial index but stays
    // in the table for the fingerprint lookup.
    stamp_delivered(&orch.db.local, &[first[0].id.clone()], "ev-1")
        .await
        .unwrap();
    assert!(pending(&orch, "j-watch").await.is_empty());

    // Same diffstat -> skipped, no re-wake.
    run_review_push(&orch).await;
    assert!(
        pending(&orch, "j-watch").await.is_empty(),
        "an unchanged reviewable state must not re-create a review push"
    );
}

#[tokio::test]
async fn changed_diffstat_creates_new_review_after_delivery() {
    // New commits change the diffstat -> a fresh review push, even after the
    // first was delivered.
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
async fn mergeability_only_change_does_not_refire_review() {
    // A mergeability settle touches non-diffstat columns only -> same
    // fingerprint -> no new review push.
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

// --- CAIRN-1891: the PR-open edge of the review push ---------------------

#[tokio::test]
async fn pr_open_with_quiescent_producer_pushes_one_review() {
    // The producing builder's head turn is complete (quiescent) and the PR is
    // now open -> exactly one review to the watcher, never to the producing
    // node itself. This is the wake the create-pr idle edge cannot fire.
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
    // The quiescence gate: a producing node still mid-turn (a `synchronize`
    // landing during active work) does NOT fire a review.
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
    // A producing node self-suspended on its own work (yielded waiting on a
    // dependency/sub-agent) is not quiescent either -> no review.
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
    // The live CAIRN-1891 job-identity bug: the merge_request is owned by a
    // separate pr-action node (blocked while the PR is open -> a running turn,
    // never quiescent), while the builder that did the work is a DIFFERENT job
    // on the same branch. Gating on `mr.job_id` would always bail; the gate
    // must resolve and check the builder via `source_branch`.
    let db = test_db().await;
    seed(&db, "initial").await; // builder j-prod: branch 'b', turn complete (quiescent)
                                // The pr-action node owns the merge_request and — reproducing the live
                                // shape — has NO joinable execution (execution_id NULL), so an arm-1 query
                                // that joined through mr.job_id would drop the row and read the open PR as
                                // unreviewable. The builder (j-prod) is the joinable node.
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
    // Head SHA is the precise change key: two different commits can share a
    // diffstat, so a real new commit must re-review even when +/- is unchanged.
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

    // New commit, SAME diffstat, different head SHA -> must re-fire.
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

    // Base-advance replays move head_sha too. One that kept the branch's own
    // patch is the same reviewed state: not yet compared, compared unchanged or
    // unreadable, or a merge-mode catch-up that records no comparison.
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
        // Another branch's comparison of the same commits is not this replay's.
        script.push_str(&comparison("other", before, after, "changed"));
        orch.db.local.execute_script(script).await.unwrap();
        run_pr_open(&orch).await;
        assert!(
            pending(&orch, "j-watch").await.is_empty(),
            "a patch-preserving replay to {after} must not re-wake the reviewers"
        );
    }

    // A replay that changed the branch's own patch is a new reviewed state.
    orch.db
        .local
        .execute_script(replay("sha-r3", "sha-r4", Some("changed")))
        .await
        .unwrap();
    run_pr_open(&orch).await;
    let changed = pending(&orch, "j-watch").await;
    assert_eq!(changed.len(), 1, "a changed replay must re-fire the review");
    stamp_delivered(&orch.db.local, &[changed[0].id.clone()], "ev-3")
        .await
        .unwrap();

    // An owner commit has no acceptance row on this project's branch: an
    // accepted install of the same commits on another branch or project does
    // not make it a replay, so it fires.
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
    // Both edges run the same row creator: the PR-open edge creates the
    // review, and a subsequent node-idle edge against the unchanged diffstat
    // is deduped by the same fingerprint logic to the one undelivered row.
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
    // The CAIRN-2410 incident, reconstructed. A builder's `create-pr` artifact
    // auto-confirms on write (CAIRN-1219); the coordinator's node-idle edge
    // pushes a review with an `artifact:` fingerprint while no merge_requests
    // row exists yet. The PR opens ~42ms later. Before the fix the PR-open edge
    // never ran on the first-class PR-node path, so this second edge never
    // re-fired and the wake was lost. Now the idle-edge artifact push, then the
    // PR opening, then the PR-open edge supersedes the SAME review:{issue} row to
    // a `pr:` fingerprint on a rousing push that wakes the idle watcher.
    let db = test_db().await;
    seed(&db, "initial").await;
    // The reviewable artifact is a CONFIRMED create-pr (the auto-confirm the
    // incident hinges on), and there is no merge_requests row yet.
    insert_artifact(&db, "create-pr", 1).await;
    let orch = test_orchestrator(db);

    // Idle edge fires first: one review push fingerprinted on the artifact.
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

    // The PR opens: the merge_requests row lands (the 42ms-late seed).
    insert_open_pr(&orch.db.local).await;

    // The PR-open edge re-evaluates the same review key. The reviewable ref is
    // now the open PR, so the fingerprint changes to `pr:` and the row is
    // superseded in place — still exactly one undelivered review.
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

// --- CAIRN-2483: the issue-quiescence gate -------------------------------

#[tokio::test]
async fn in_flight_turn_end_checks_do_not_defer_the_review() {
    // Detached advisory checks may outlive the child work. They must not suppress
    // the coordinator's only durable wake once the issue itself is quiescent.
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
    // The pr action opening the PR (a pending/running action_run) keeps the issue
    // unsettled until it terminalizes or blocks (the open-PR human gate).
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

    // The action blocks (PR open, human gate) -> settled -> the review fires.
    orch.db
        .local
        .execute_script("UPDATE action_runs SET status='blocked' WHERE id='ar-pr';")
        .await
        .unwrap();
    run_review_push(&orch).await;
    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
}

fn pr_node() -> crate::models::RecipeNode {
    crate::models::RecipeNode {
        id: "pr".into(),
        name: "pr".into(),
        node_type: crate::models::RecipeNodeType::Pr,
        position: crate::models::NodePosition { x: 0.0, y: 0.0 },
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

/// A build-recipe child whose builder has handed off: create-pr written, the
/// PR open, and the `pr` action run still `running` (pushing, opening).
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
    // rs/2263: the builder obtained its verdicts on the head before handing
    // off, so the turn-end wave settled from recorded verdicts while the pr
    // action was still opening the PR. Every edge so far saw an unsettled
    // issue; the run reaching its open-PR gate is the last fact to settle.
    let orch = seed_pr_action_running().await;
    run_review_push(&orch).await; // the turn-end wave completing
    run_pr_open(&orch).await; // the PR-open edge, inside the still-running action
    assert!(pending(&orch, "j-watch").await.is_empty());

    crate::execution::actions::complete_action_run(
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

    // A later edge over the same reviewed state adds nothing.
    run_review_push(&orch).await;
    assert_eq!(pending(&orch, "j-watch").await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_action_run_with_reviewable_output_wakes_the_reviewer() {
    // A run that fails after the PR opened leaves the PR for the reviewer to
    // judge; failing is as much an end of running as reaching the gate.
    let orch = seed_pr_action_running().await;
    run_review_push(&orch).await;
    assert!(pending(&orch, "j-watch").await.is_empty());

    let runtime = crate::workflow_host::runtime(&orch);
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
    use crate::orchestrator::TurnEndCancel;
    let cancel = TurnEndCancel::default();
    assert!(!cancel.is_cancelled());
    cancel.cancel(crate::orchestrator::TurnEndCancelReason::IssueResolved);
    assert!(cancel.is_cancelled());
    let reason = tokio::time::timeout(std::time::Duration::from_secs(1), cancel.cancelled())
        .await
        .expect("an already-cancelled token resolves without blocking");
    assert_eq!(
        reason,
        crate::orchestrator::TurnEndCancelReason::IssueResolved
    );
}

#[tokio::test]
async fn turn_end_cancel_wakes_a_parked_waiter() {
    use crate::orchestrator::TurnEndCancel;
    let cancel = TurnEndCancel::default();
    let waiter = {
        let cancel = cancel.clone();
        cairn_common::task::spawn(async move { cancel.cancelled().await })
    };
    // Let the waiter park on `notified()` before signalling.
    tokio::task::yield_now().await;
    cancel.cancel(crate::orchestrator::TurnEndCancelReason::BranchAdvanced);
    let reason = tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("cancel wakes the parked waiter")
        .expect("the waiter task joins cleanly");
    assert_eq!(
        reason,
        crate::orchestrator::TurnEndCancelReason::BranchAdvanced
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
        crate::orchestrator::TurnEndCancelReason::IssueResolved,
    );
    assert!(
        slot.is_cancelled(),
        "the cancel lever signals the in-flight suite's token"
    );
    assert_eq!(
        slot.cancel().cancelled().await,
        crate::orchestrator::TurnEndCancelReason::IssueResolved,
        "the cause travels with the cancellation signal"
    );
    orch.cancel_turn_end_checks(
        "j-prod",
        crate::orchestrator::TurnEndCancelReason::BranchAdvanced,
    );
    assert_eq!(
        slot.cancel().cancelled().await,
        crate::orchestrator::TurnEndCancelReason::IssueResolved,
        "a later producer cannot overwrite the cause that cancelled the wave"
    );

    drop(slot);
    // After release the slot is free again and a stale cancel is a no-op.
    orch.cancel_turn_end_checks(
        "j-prod",
        crate::orchestrator::TurnEndCancelReason::BranchAdvanced,
    );
    assert!(orch.try_begin_turn_end_checks("j-prod", "a-third").is_ok());
}

#[tokio::test]
async fn branch_advance_cancels_the_in_flight_review_suite() {
    // A commit sealing mid-turn advances the branch; the branch-advance hook
    // cancels the job's in-flight when:review suite so its heavy compiles stop
    // starving the builder's own when:write checks. Idempotent afterward.
    let db = test_db().await;
    let orch = test_orchestrator(db);

    let slot = orch
        .try_begin_turn_end_checks("j-prod", "a-advanced")
        .expect("claim the job's single-flight slot");
    assert!(!slot.is_cancelled());

    crate::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-prod",
        crate::execution::checks::BranchAdvance::Commit,
    )
    .await;
    assert!(
        slot.is_cancelled(),
        "a sealed commit cancels the in-flight review suite for the job"
    );

    // No job row backs `j-prod` here, so the successor the release arms
    // withdraws itself without claiming the slot.
    drop(slot);
    // No suite in flight ⇒ the branch-advance cancel is a harmless no-op, and the
    // single-flight slot remains claimable.
    crate::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-prod",
        crate::execution::checks::BranchAdvance::Commit,
    )
    .await;
    assert!(orch.try_begin_turn_end_checks("j-prod", "a-after").is_ok());
}

/// A base advance that replays the branch without changing its own patch leaves
/// the running wave alone, however many land while it runs: its verdict is still
/// the verdict about the change the branch claims, and withdrawing it on every
/// merge is how cairn/4210 lost four waves in fifteen minutes and recorded
/// nothing. Nothing is re-armed when it ends, because nothing was superseded. A
/// commit, or a replay that altered the patch, still withdraws it.
#[tokio::test]
async fn a_base_replay_that_keeps_the_patch_keeps_the_wave_and_a_commit_withdraws_it() {
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);
    let kept = crate::execution::checks::BranchAdvance::BaseReplay {
        comparison: crate::orchestrator::base_advance::ReplayComparison::Unchanged,
    };

    let wave = orch
        .try_begin_turn_end_checks("j-prod", "a-kept")
        .expect("claim the wave's single-flight slot");
    for _ in 0..4 {
        crate::execution::checks::cancel_stale_review_on_branch_advance(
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
        crate::execution::checks::BranchAdvance::Commit,
        crate::execution::checks::BranchAdvance::BaseReplay {
            comparison: crate::orchestrator::base_advance::ReplayComparison::Changed,
        },
    ] {
        // A fresh node per advance: the successor each withdrawal arms holds
        // the slot for the rest of its test.
        let db = test_db().await;
        seed(&db, "initial").await;
        attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
        let orch = test_orchestrator(db);
        let wave = orch
            .try_begin_turn_end_checks("j-prod", "a-withdrawn")
            .expect("the slot is free");
        crate::execution::checks::cancel_stale_review_on_branch_advance(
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

/// An unreadable comparison does not supersede even a busy node's wave, and
/// a later comparison is free to prove that the patch really changed.
#[tokio::test]
async fn unreadable_replay_keeps_the_wave_until_a_later_changed_comparison() {
    use crate::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
    use crate::orchestrator::base_advance::ReplayComparison;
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
            comparison: ReplayComparison::Changed,
        },
    )
    .await;
    assert!(wave.is_cancelled());
}

/// Two jobs on one branch and one job on another, so a branch-advance can be
/// asked to distinguish them — plus a second project carrying a job on a branch
/// of the SAME name, which only project scoping can tell apart.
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

/// A task commits into the branch it inherited from the node that owns it. The
/// node's in-flight review wave is now keyed to a tree that no longer exists, so
/// it must be cancelled even though the commit arrived under a different job id
/// — the gap that let a full exclusive lane keep burning against a superseded
/// tree and then throw its verdicts away.
#[tokio::test]
async fn a_commit_supersedes_every_review_suite_on_the_same_branch() {
    let db = test_db().await;
    seed_branch_sharers(&db).await;
    let orch = test_orchestrator(db);

    let node = orch.try_begin_turn_end_checks("j-node", "a-node").unwrap();
    let other = orch
        .try_begin_turn_end_checks("j-other", "a-other")
        .unwrap();

    crate::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-task",
        crate::execution::checks::BranchAdvance::Commit,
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

/// A branch name identifies a tree only inside one repository. Names like `main`
/// recur across projects and generated names are unique only per project, so
/// matching a branch by name alone would let a commit in one project destroy
/// live review waves in an unrelated one whose tree it never touched.
#[tokio::test]
async fn a_commit_spares_a_same_named_branch_in_another_project() {
    let db = test_db().await;
    seed_branch_sharers(&db).await;
    let orch = test_orchestrator(db);

    let near = orch.try_begin_turn_end_checks("j-node", "a-near").unwrap();
    let far = orch.try_begin_turn_end_checks("j-far", "a-far").unwrap();

    crate::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-task",
        crate::execution::checks::BranchAdvance::Commit,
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

/// The committing job's own suite is cancelled even when its branch is unknown,
/// so an unreadable or branchless job row degrades to the previous behavior
/// rather than to no cancellation at all.
#[tokio::test]
async fn a_branchless_job_still_cancels_its_own_suite() {
    let db = test_db().await;
    let orch = test_orchestrator(db);

    let own = orch
        .try_begin_turn_end_checks("j-unknown", "a-own")
        .unwrap();
    crate::execution::checks::cancel_stale_review_on_branch_advance(
        &orch,
        "j-unknown",
        crate::execution::checks::BranchAdvance::Commit,
    )
    .await;
    assert!(own.is_cancelled());
}

// --- CAIRN-3154: only a turn that really ended earns a review wave -------

/// Replace `j-prod`'s single turn with one in `state`, yielded for `reason`
/// when given, so the turn-end hook reads one deterministic head turn.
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

/// Did the turn-end hook schedule a review wave for `job_id`? The hook claims
/// the job's single-flight slot before detaching the suite, so the slot is the
/// observable.
///
/// Deterministic: the suite is spawned onto the orchestrator's runtime, which in
/// a test is the test's own current-thread runtime, so the detached suite — the
/// only party that releases the slot — cannot poll until the test next awaits.
fn wave_scheduled(orch: &Orchestrator, job_id: &str) -> bool {
    orch.turn_end_checks_in_flight(job_id)
}

/// The reported defect: the heavy `when:review` suites fired at the turn end of
/// EVERY job, so a builder that delegated work multiplied minutes of exclusive
/// machine time by its sub-agent turn count, all against intermediate trees
/// nobody reviews. A delegated task is materialized into the DAG with no node
/// of its own to ship from, so its turn end now schedules nothing (CAIRN-3334).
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

    // The builder it belongs to is unaffected: its branch is the one that ships.
    spawn_turn_end_checks(&orch, "j-prod", None);
    assert!(
        wave_scheduled(&orch, "j-prod"),
        "the builder whose branch ships the PR still runs its review cadence"
    );
}

/// Scoping is by recipe topology, not by agent name: within the SAME recipe the
/// planner (whose output terminates in a plan artifact) and the review node
/// (which has no context-out at all) run nothing, while the builder does.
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

/// Startup must re-derive the review wake for a job the check cadence skips
/// (CAIRN-3347). A planner parked at its plan gate is settled, owns reviewable
/// output, and ships no PR — so a re-arm that only re-spawns the cadence restores
/// nothing for it, and its coordinator stays asleep across the restart.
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

    super::rearm_review_checks_on_startup(&orch).await;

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

/// Every settled stored status is a re-arm candidate, including `cancelled`
/// (CAIRN-3347). The recompute hook filters derived *transitions* and so can
/// never see an archived job — cancellation is an explicit sticky override the
/// sweep skips — which makes this query the only place archived-but-reviewable
/// work can reach its watcher.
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

        super::rearm_review_checks_on_startup(&orch).await;

        let pending = list_pending(&orch.db.local, "j-watch").await.unwrap();
        assert_eq!(
            pending.iter().filter(|p| p.key == REVIEW_KEY).count(),
            1,
            "a settled '{status}' job owning reviewable output must reach its watcher"
        );
    }
}

/// The re-arm now runs as a detached task after the transport is already serving
/// (CAIRN-3382), which is safe for exactly one reason: it is idempotent across
/// boots. This pins both halves of that claim — a task-spawned re-arm reaches the
/// same outcome the blocking one did, and running it a second time (the next boot
/// after one that was interrupted or never finished) neither duplicates the
/// watcher's wake nor changes what it points at.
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

    // Boot one, spawned rather than awaited inline — what the runtime now does.
    let first_waves = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move { super::rearm_review_checks_on_startup(&orch).await })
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

    // Boot two, over state boot one already re-armed.
    let second_waves = super::rearm_review_checks_on_startup(&orch).await;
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

/// The launchability guard, at the moment it is cheapest to honour: a wave for
/// a resolved issue or a cancelled job is never armed at all, so it claims no
/// single-flight slot and spends no minutes planning against a tree nobody will
/// review (CAIRN-3345).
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
    // The issue-scoped lever the merge/close path pulls: every job of the issue
    // with an in-flight suite is signalled to quit (CAIRN-2648).
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);

    let slot = orch
        .try_begin_turn_end_checks("j-prod", "a-resolving")
        .expect("claim the builder job's slot");
    assert!(!slot.is_cancelled());

    crate::execution::checks_turn_end::cancel_turn_end_checks_for_issue(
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

    let owner = crate::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
        .expect("persist owner attempt");
    crate::execution::checks_turn_end::transition_turn_end_attempt(
        &orch, "j-prod", &owner, "claimed", None,
    )
    .expect("claim owner");
    let successor = crate::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod")
        .expect("persist successor attempt");
    crate::execution::checks_turn_end::transition_turn_end_attempt(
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
        Ok::<_,crate::storage::DbError>(found)
    })).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&(owner.clone(), "claimed".to_string())));
    assert!(rows.contains(&(successor.clone(), "superseded".to_string())));
    let current =
        crate::execution::checks_turn_end::current_turn_end_attempt(&orch.db.local, "j-prod")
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
        let id =
            crate::execution::checks_turn_end::request_turn_end_attempt(&orch, "j-prod").unwrap();
        crate::execution::checks_turn_end::transition_turn_end_attempt(
            &orch, "j-prod", &id, state, None,
        )
        .unwrap();
    }

    crate::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(&orch).await;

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
                Ok::<_, crate::storage::DbError>(found)
            })
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows
        .iter()
        .all(|(state, reason)| state == "failed" && reason.contains("host restarted")));
}

// --- cairn/4690: the turn-end slot cannot leak, and a refused turn end is owed ---

/// Every attempt row for `job_id` as `(id, state, reason)`, oldest first.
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
            Ok::<_, crate::storage::DbError>(found)
        })
    })
    .await
    .unwrap()
}

/// A second builder on `e-rev` whose last turn completed, so a turn end arms
/// its review wave. Fault-injection tests use one of these: the fault seam is
/// keyed by job id, and no other test uses these ids.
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

/// A claimed attempt and the slot it holds, as the turn-end hook leaves them.
fn claimed_slot(orch: &Orchestrator, job_id: &str) -> (String, crate::orchestrator::TurnEndSlot) {
    let id = crate::execution::checks_turn_end::request_turn_end_attempt(orch, job_id).unwrap();
    crate::execution::checks_turn_end::transition_turn_end_attempt(
        orch, job_id, &id, "claimed", None,
    )
    .unwrap();
    let slot = orch
        .try_begin_turn_end_checks(job_id, &id)
        .expect("the slot is free");
    (id, slot)
}

/// The immutable facts a wave that sealed `head` publishes.
fn plan_at(head: &str) -> Arc<crate::execution::checks_turn_end::WavePlan> {
    Arc::new(crate::execution::checks_turn_end::WavePlan {
        base_lint: None,
        capture: None,
        governing_revision: None,
        head: head.to_string(),
        base: String::new(),
        tree_hash: String::new(),
        checks: Default::default(),
        applicable_names: Default::default(),
        input_hashes: Default::default(),
        expected_toolchain: String::new(),
        unsupported: Default::default(),
    })
}

/// A failed `claimed` write used to return while holding the slot, so every
/// later turn end for the job was `superseded` until the host restarted.
#[tokio::test]
async fn a_claim_write_failure_leaves_the_slot_free_and_the_attempt_failed() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_shipping_builder(&db, "j-claim-fault").await;
    let orch = test_orchestrator(db);

    crate::execution::checks_turn_end::transition_faults::fail("j-claim-fault", "claimed", 1);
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

/// A panic in the detached wave never reached the release, which left the slot
/// held by nothing.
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

/// A guard dropped after someone else terminalized its attempt keeps their
/// reason: the spawn-failure path records why the wave never ran, and the
/// guard inside the dropped future must not overwrite it.
#[tokio::test]
async fn an_abandoned_guard_never_overwrites_a_terminal_state() {
    let db = test_db().await;
    seed(&db, "initial").await;
    let orch = test_orchestrator(db);
    let (id, slot) = claimed_slot(&orch, "j-prod");
    crate::execution::checks_turn_end::transition_turn_end_attempt(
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

/// A terminal write that keeps failing used to retain the slot. Releasing it
/// behind a non-terminal row is safe; holding it made the job permanently
/// superseded.
#[tokio::test]
async fn a_terminal_write_failure_still_releases_the_slot() {
    let db = test_db().await;
    seed(&db, "initial").await;
    insert_shipping_builder(&db, "j-terminal-fault").await;
    let orch = test_orchestrator(db);
    let (id, slot) = claimed_slot(&orch, "j-terminal-fault");

    crate::execution::checks_turn_end::transition_faults::fail("j-terminal-fault", "completed", 3);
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

/// A release is the holder's own: a late one from an older wave never frees the
/// slot a newer wave holds.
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

/// A live turn must not discard the released wave's successor. A resolved
/// issue, unlike a resumed turn, really does end the review obligation.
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

/// The edges that are not turn ends never mark a running wave owed: its own
/// release arms whatever its job is owed.
#[tokio::test]
async fn a_recovery_edge_leaves_a_running_wave_alone() {
    let db = test_db().await;
    seed(&db, "initial").await;
    attach_build_topology(&db, "j-prod", NodeRole::Builder).await;
    let orch = test_orchestrator(db);
    let (_wave, slot) = claimed_slot(&orch, "j-prod");

    assert!(!super::review_push::spawn_review_wave_unless_in_flight(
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

impl crate::services::EventEmitter for ChangeSink {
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

/// A live checks view refetches on a `check_result_cache` change and does not
/// poll while no lane reads as running, so every move of a review wave's board
/// must announce one. Without it, a panel open at submission kept every member
/// `queued` for the whole wave.
#[tokio::test]
async fn every_move_of_a_review_waves_board_announces_a_check_change() {
    let db = test_db().await;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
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
        crate::resource_support::testing::port(),
    )
    .build();
    let plan = crate::execution::selection::CheckPlan {
        workspace_inputs_reusable: true,
        name: "rust-tests".into(),
        applies: true,
        command: "true".into(),
        scope: crate::execution::selection::CheckScope::Full,
        resource_class: crate::config::project_settings::CheckResourceClass::Shared,
        verdict_environment_names: Vec::new(),
        verdict_platforms: Vec::new(),
        reuse_refusal: None,
        verdict_runtime: Vec::new(),
        verdict_executor_ids: None,
        config_error: None,
        memory_class: Default::default(),
    };
    let board = crate::execution::checks_turn_end::review_wave_board(
        &orch,
        "j-prod",
        &[(plan, "input".to_string())],
    );
    let check_changes = || {
        sink.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(event, payload)| {
                event == "db-change" && payload["table"] == "check_result_cache"
            })
            .count()
    };

    board.transition(0, "running", None);
    assert_eq!(check_changes(), 1, "a member starting is announced");
    board.transition(0, "finished", Some("finished in 2s (exit 0)".into()));
    assert_eq!(check_changes(), 2, "a member finishing is announced");
}

/// Use the artifact writer's actual declared contract, rather than inserting an
/// unconfirmed row that an ungated writer could never produce.
async fn gated_output_fixture(name: &str, policy: &str) -> (Orchestrator, String) {
    let db = test_db().await;
    seed(&db, "initial").await;
    let yaml = crate::execution::report_resolution::REPORT_RECIPE_YAML
        .replace("artifactType: summary", &format!("artifactType: {name}"))
        .replace("confirmPolicy: user", &format!("confirmPolicy: {policy}"));
    let recipe = crate::models::RecipeFile::from_yaml(&yaml)
        .unwrap()
        .into_recipe(None, Some("p-rev".into()));
    let worker = recipe
        .nodes
        .iter()
        .find(|node| node.node_type == crate::models::RecipeNodeType::Agent)
        .unwrap()
        .id
        .clone();
    let snapshot = crate::models::ExecutionSnapshot::new(
        crate::models::RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        crate::models::TriggerContext {
            issue_id: Some("i-rev".into()),
            project_id: "p-rev".into(),
            trigger_type: crate::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    db.execute(
        "UPDATE executions SET snapshot=?1 WHERE id='e-rev'",
        (snapshot.to_json().unwrap(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id=?1, branch=NULL WHERE id='j-prod'",
        (worker,),
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
           VALUES('review-thread','p-rev','reviews','active','none',1,1);
         UPDATE issues SET parent_thread_id='review-thread', parent_issue_id=NULL, parent_job_id=NULL WHERE id='i-rev';",
    )
    .await
    .unwrap();
    let owner = crate::threads::ensure_thread_session(&db, "review-thread")
        .await
        .unwrap();
    (test_orchestrator(db), owner)
}

async fn write_declared_review_output(orch: &Orchestrator, name: &str, task: Option<&str>) {
    let request = crate::mcp::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        run_id: Some("r-prod".into()),
        tool: "write".into(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    crate::mcp::handlers::comments_artifacts::write_artifact_change(
        orch,
        &request,
        "prj",
        7,
        1,
        "builder",
        task,
        Some(name),
        &if task.is_some() {
            serde_json::json!({"content": "Measured result"})
        } else {
            serde_json::json!({"result": "Measured result"})
        },
        false,
        false,
        None,
    )
    .await
    .expect("declared output is written through the real artifact door");
}

async fn review_row_count(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM attention_pushes WHERE key='review:cairn://p/prj/7'",
                        (),
                    )
                    .await?;
                rows.next().await?.unwrap().i64(0)
            })
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn gated_report_and_arbitrary_declared_output_wake_thread_then_confirmation_stays_quiet() {
    for name in ["report", "measurement-summary"] {
        let (orch, owner) = gated_output_fixture(name, "user").await;
        write_declared_review_output(&orch, name, None).await;
        run_review_push(&orch).await;
        let first = pending(&orch, &owner).await;
        assert_eq!(
            first.len(),
            1,
            "{name}: the thread that can confirm is told"
        );
        assert_eq!(first[0].key, REVIEW_KEY);
        assert_eq!(first[0].wake, Wake::Wake);
        assert_eq!(
            first[0].content_ref,
            format!("cairn://p/prj/7/1/builder/{name}")
        );
        assert!(pending(&orch, "j-prod").await.is_empty());
        // Other explicit subscribers may also receive this review. Deliver all
        // copies before confirmation so a new receipt cannot hide in coalescing.
        for recipient in [owner.as_str(), "j-watch"] {
            let rows = pending(&orch, recipient).await;
            let ids = rows.iter().map(|p| p.id.clone()).collect::<Vec<_>>();
            stamp_delivered(&orch.db.local, &ids, "ev-output-read")
                .await
                .unwrap();
        }
        let before = review_row_count(&orch).await;
        let operator = crate::execution::checkpoints::Confirmer::Operator(
            cairn_common::identity::PrincipalRef::Machine {
                device_id: "test-desktop".into(),
            },
        );
        crate::execution::checkpoints::confirm_gated_artifact(&orch, "j-prod", &operator, None)
            .await
            .expect("the operator confirms the declared output");
        run_review_push(&orch).await;
        assert_eq!(
            review_row_count(&orch).await,
            before,
            "{name}: confirmation mints no review"
        );
        assert!(pending(&orch, &owner).await.is_empty());
    }
}

#[tokio::test]
async fn user_gated_orphan_does_not_wake_an_unrelated_subscriber() {
    let (orch, owner) = gated_output_fixture("report", "user").await;
    orch.db
        .local
        .execute(
            "UPDATE issues SET parent_thread_id=NULL WHERE id='i-rev'",
            (),
        )
        .await
        .unwrap();
    write_declared_review_output(&orch, "report", None).await;
    run_review_push(&orch).await;
    assert_eq!(
        review_row_count(&orch).await,
        0,
        "only the operator can confirm this orphan"
    );
    assert!(pending(&orch, &owner).await.is_empty());
    assert!(pending(&orch, "j-watch").await.is_empty());
}

#[tokio::test]
async fn auto_node_output_and_task_return_are_confirmed_and_never_reviewable() {
    let (orch, owner) = gated_output_fixture("report", "auto").await;
    write_declared_review_output(&orch, "report", None).await;
    orch.db.local.execute_script(
        "INSERT INTO jobs(id,project_id,issue_id,execution_id,parent_job_id,status,uri_segment,node_name,created_at,updated_at)
           VALUES('j-task-return','p-rev','i-rev','e-rev','j-prod','complete','probe','probe',1,1);"
    ).await.unwrap();
    write_declared_review_output(&orch, "return", Some("probe")).await;
    let flags = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(
            "SELECT confirmed FROM artifacts WHERE job_id IN ('j-prod','j-task-return')", ()
        ).await?;
                let mut flags = Vec::new();
                while let Some(row) = rows.next().await? {
                    flags.push(row.i64(0)?);
                }
                Ok::<_, crate::storage::DbError>(flags)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        flags,
        vec![1, 1],
        "both real writers persist ungated output confirmed"
    );
    // Older delegated returns were stored unconfirmed despite having no gate.
    orch.db
        .local
        .execute(
            "UPDATE artifacts SET confirmed=0 WHERE job_id='j-task-return'",
            (),
        )
        .await
        .unwrap();
    assert!(
        super::review_push::review_artifact_ref(&orch.db.local, "prj", 7, "j-task-return")
            .await
            .unwrap()
            .is_none(),
        "an unconfirmed historical return is not a confirmation gate"
    );
    run_review_push(&orch).await;
    super::rearm_review_checks_on_startup(&orch).await;
    assert_eq!(review_row_count(&orch).await, 0);
    assert!(pending(&orch, &owner).await.is_empty());
}

#[tokio::test]
async fn pending_report_head_is_rearmed_once_across_two_boots_even_after_delivery() {
    let (orch, owner) = gated_output_fixture("report", "user").await;
    write_declared_review_output(&orch, "report", None).await;
    write_declared_review_output(&orch, "report", None).await;
    super::rearm_review_checks_on_startup(&orch).await;
    let first = pending(&orch, &owner).await;
    assert_eq!(first.len(), 1, "only the pending chain head is offered");
    assert_eq!(first[0].content_ref, "cairn://p/prj/7/1/builder/report");
    assert_eq!(first[0].wake, Wake::Wake);
    let fingerprint = latest_push_fingerprint(&orch.db.local, &owner, REVIEW_KEY)
        .await
        .unwrap()
        .flatten()
        .unwrap();
    assert!(fingerprint.starts_with("artifact:2:"), "{fingerprint}");
    for recipient in [owner.as_str(), "j-watch"] {
        let ids = pending(&orch, recipient)
            .await
            .into_iter()
            .map(|p| p.id)
            .collect::<Vec<_>>();
        stamp_delivered(&orch.db.local, &ids, "ev-boot-one")
            .await
            .unwrap();
    }
    let before = review_row_count(&orch).await;
    super::rearm_review_checks_on_startup(&orch).await;
    assert!(
        pending(&orch, &owner).await.is_empty(),
        "the delivered fingerprint survives the next boot"
    );
    assert_eq!(review_row_count(&orch).await, before);
}

#[tokio::test]
async fn user_gated_report_routes_to_its_node_parent() {
    let (orch, thread_owner) = gated_output_fixture("report", "user").await;
    orch.db
        .local
        .execute(
            "UPDATE issues SET parent_thread_id=NULL, parent_issue_id='i-watch-parent', parent_job_id='j-watch' WHERE id='i-rev'",
            (),
        )
        .await
        .unwrap();
    write_declared_review_output(&orch, "report", None).await;
    run_review_push(&orch).await;
    let reviews = pending(&orch, "j-watch").await;
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].wake, Wake::Wake);
    assert_eq!(reviews[0].content_ref, "cairn://p/prj/7/1/builder/report");
    assert!(pending(&orch, &thread_owner).await.is_empty());
    assert!(pending(&orch, "j-prod").await.is_empty());
}
