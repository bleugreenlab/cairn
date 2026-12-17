use std::sync::Arc;

use super::*;
use crate::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use cairn_db::storage::metrics::{NewMetric, Validation};
use serde_json::json;

const DAY: i64 = 86_400_000;
const MERGE: &str = "1111111111111111111111111111111111111111";
const BASE: &str = "2222222222222222222222222222222222222222";
const BOOT_WITH: &str = "3333333333333333333333333333333333333333";
const BOOT_WITHOUT: &str = "4444444444444444444444444444444444444444";

/// What a test merge carries: the commit the landing recorded, and what the
/// store answers when the scheduler resolves the start afterwards.
#[derive(Debug, Clone, Default)]
struct FreezeInputs {
    merge_commit: Option<String>,
    base_commit: Option<String>,
    live_at: LiveAtRead,
    boot: BootStart,
}

/// A store that answers at once.
struct Answer(StartInputs);

impl StartSource for Answer {
    fn read(
        &self,
        _project_id: String,
        _merge_commit: Option<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<StartInputs, String>> {
        let answer = self.0.clone();
        Box::pin(async move { Ok(answer) })
    }
}

/// A store that fails its first read and answers every later one, counting.
struct Flaky(std::sync::atomic::AtomicUsize);

impl StartSource for Flaky {
    fn read(
        &self,
        _project_id: String,
        _merge_commit: Option<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<StartInputs, String>> {
        let call = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if call == 0 {
                Err("the store is unreadable".to_string())
            } else {
                Ok(StartInputs::default())
            }
        })
    }
}

/// A store that never answers.
struct Never;

impl StartSource for Never {
    fn read(
        &self,
        _project_id: String,
        _merge_commit: Option<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<StartInputs, String>> {
        Box::pin(futures_util::future::pending())
    }
}

struct FixedClock(i64);

impl cairn_core_base::services::Clock for FixedClock {
    fn now(&self) -> i64 {
        self.0
    }
    fn now_u64(&self) -> u64 {
        self.0 as u64
    }
}

/// A boot contains the merge exactly when it was built from `BOOT_WITH`.
struct Graph;

impl Containment for Graph {
    fn contains<'a>(
        &'a self,
        _project: &'a str,
        target_commit: &'a str,
        boot_commit: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Result<bool, String>> {
        let answer = target_commit == MERGE && boot_commit == BOOT_WITH;
        Box::pin(async move { Ok(answer) })
    }
}

fn boot(commit: Option<&str>, booted_at_ms: i64) -> RunnerBoot {
    RunnerBoot {
        booted_at: booted_at_ms / 1_000,
        version: "0.0.0".into(),
        build_id: "test".into(),
        source_commit: commit.map(str::to_string),
        build_change: None,
    }
}

fn now() -> i64 {
    // Whole seconds, so a resolve's clock and the filing agree to the ms.
    chrono::Utc::now().timestamp() * 1_000
}

struct Fixture {
    orch: Orchestrator,
    db: Arc<LocalDb>,
    push: i64,
    sql: i64,
}

fn new_metric(name: &str, source: SourceKind, cadence: Option<i64>) -> NewMetric {
    NewMetric {
        project_id: "p".into(),
        name: name.into(),
        owner_thread_id: "t-h".into(),
        owner_name: "harness".into(),
        source,
        sql: cadence.map(|_| "SELECT 1.0".to_string()),
        cadence_seconds: cadence,
        unit: None,
        description: None,
        validation_issue_uri: None,
        validation: Validation::Validated,
        alert: None,
        created_by: "agent".into(),
    }
}

async fn define(db: &LocalDb, new: NewMetric) -> i64 {
    db.exclusive(move |conn| {
        let new = new.clone();
        Box::pin(async move { metrics_store::insert_metric_conn(conn, &new, 1).await })
    })
    .await
    .unwrap()
    .unwrap()
}

/// An issue's authorship as an agent at `node` records it: the principal
/// and the appearance it was verified by.
fn authorship(node: &str) -> (String, String) {
    let principal = json!({"kind": "agent", "node": node, "run_id": "r"});
    let appearance = json!({
        "principal": principal,
        "transport": "resource_patch",
        "address": {"kind": "resource", "node": node},
        "verification": {"method": "node_session", "status": "verified", "issuer": null,
            "subject": null, "session": "r", "credential_ref": null,
            "strength": "session-bound", "verified_at": 1},
        "at": 1, "sequence": null, "delegation": [], "terminal_represented": null
    });
    (principal.to_string(), appearance.to_string())
}

/// Project `p` with an active `harness` thread (with a run) that filed
/// issue 1, a closed `old` thread (with a session) that filed issue 2, a
/// push metric `m.push` and an SQL metric `m.sql` read daily.
async fn fixture(name: &str) -> Fixture {
    let local = cairn_core_base::storage::migrated_test_db(name).await;
    let repo = tempfile::tempdir().unwrap().keep();
    local
        .execute_script(format!(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','p','{}',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t-h','p','harness','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t-old','p','old','active','none',1,1);",
            repo.display()
        ))
        .await
        .unwrap();
    for (id, number, node) in [
        ("i1", 1, "cairn://p/p/harness"),
        ("i2", 2, "cairn://p/p/old"),
    ] {
        let (principal, appearance) = authorship(node);
        local
            .execute(
                "INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                   created_at, updated_at, author_principal_json, appearance_snapshot_json)
                 VALUES(?1,'p',?2,'issue','active','idle','none',1,1,?3,?4)",
                params![id, number, principal, appearance],
            )
            .await
            .unwrap();
    }
    local
        .write(|conn| {
            Box::pin(async move {
                for (thread, run) in [("t-h", "run-h"), ("t-old", "run-old")] {
                    let job =
                        crate::threads::ensure_thread_session_conn(conn, thread, None).await?;
                    conn.execute(
                        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                         VALUES(?1,'p',?2,'live',1,1)",
                        params![run, job.as_str()],
                    )
                    .await?;
                }
                conn.execute(
                    "UPDATE threads SET status = 'closed' WHERE id = 't-old'",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let push = define(&local, new_metric("m.push", SourceKind::Push, None)).await;
    let sql = define(&local, new_metric("m.sql", SourceKind::Sql, Some(86_400))).await;
    let local = Arc::new(local);
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(local.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    )
    .build();
    Fixture {
        orch,
        db: local,
        push,
        sql,
    }
}

async fn reading(
    db: &LocalDb,
    metric: i64,
    at: i64,
    value: Option<f64>,
    n: Option<i64>,
    revision: Option<&str>,
) {
    let status = if value.is_some() { "ok" } else { "failed" };
    let error = value.is_none().then_some("boom");
    db.execute(
        "INSERT INTO metric_readings (metric_id, generation, status, at_ms, recorded_at_ms, value, n, revision, error)
         VALUES (?1, (SELECT generation FROM metrics WHERE id = ?1), ?2, ?3, ?3, ?4, ?5, ?6, ?7)",
        params![metric, status, at, value, n, revision, error],
    )
    .await
    .unwrap();
}

async fn file(
    fx: &Fixture,
    number: i32,
    success: serde_json::Value,
) -> Result<Vec<String>, String> {
    let parsed = payload::parse_success(&success)?;
    apply(
        &fx.orch,
        &cairn_common::protocol::CallbackRequest::default(),
        "p",
        number,
        parsed.value,
        false,
    )
    .await
}

async fn criteria(db: &LocalDb, issue: &str) -> Vec<Criterion> {
    let issue = issue.to_string();
    db.read(move |conn| {
        let issue = issue.clone();
        Box::pin(async move { store::issue_criteria_conn(conn, &issue).await })
    })
    .await
    .unwrap()
}

async fn one(db: &LocalDb, issue: &str) -> Criterion {
    let mut all = criteria(db, issue).await;
    assert_eq!(all.len(), 1, "{all:?}");
    all.remove(0)
}

async fn section(db: &LocalDb, issue: &'static str) -> String {
    db.read(move |conn| Box::pin(async move { render_section_conn(conn, issue).await }))
        .await
        .unwrap()
}

/// Record `issue`'s merge as the landing does (its merge commit on a merged
/// pull request), resolve it, then run the scheduler's start pass against a
/// store that answers `inputs`.
async fn merge(fx: &Fixture, issue: &str, at: i64, inputs: FreezeInputs) {
    resolve_only(fx, issue, at, inputs.merge_commit.as_deref()).await;
    resolve_pending_starts(
        &fx.orch,
        &Answer(StartInputs {
            base_commit: inputs.base_commit,
            live_at: inputs.live_at,
            boot: inputs.boot,
        }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap();
}

async fn resolve_only(fx: &Fixture, issue: &str, at: i64, merge_commit: Option<&str>) {
    if let Some(commit) = merge_commit {
        fx.db
            .execute(
                "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
                   target_branch, status, opened_at, updated_at, merged_at, merged_commit)
                 VALUES (?1, ?1, 'p', ?2, 'pr', 'branch', 'main', 'merged', 1, 1, 1, ?3)",
                params![format!("mr-{issue}"), issue, commit],
            )
            .await
            .unwrap();
    }
    let outcome = crate::issues::crud::resolve(
        &fx.db,
        &FixedClock(at / 1_000),
        issue,
        Resolution::Merged,
        "device",
    )
    .await
    .unwrap();
    nudge_all(&fx.orch, outcome.criteria_nudges);
}

async fn judge(db: &LocalDb, id: i64, at: i64) -> Vec<Nudge> {
    db.write(move |conn| Box::pin(async move { judge_due_conn(conn, id, at).await }))
        .await
        .unwrap()
}

async fn push(fx: &Fixture, metric: i64, value: f64, revision: Option<&str>, at: i64) {
    crate::orchestrator::wakes::metrics::commit_push(
        &fx.db,
        metric,
        &crate::orchestrator::wakes::metrics::Actor::Operator,
        metrics_store::Push {
            value,
            n: None,
            at_ms: None,
            revision: revision.map(str::to_string),
        },
        at,
    )
    .await
    .unwrap()
    .unwrap();
}

/// The criterion messages stored, as (recipient thread, wake, content).
async fn messages(db: &LocalDb) -> Vec<(String, String, String)> {
    db.query_all(
        "SELECT t.name, p.wake, m.content FROM messages m
           JOIN message_recipients r ON r.message_id = m.id
           JOIN jobs j ON j.id = r.recipient_job_id
           JOIN threads t ON t.id = j.thread_id
           JOIN attention_pushes p ON p.recipient = j.id AND p.key = 'direct:' || m.id
          WHERE m.id LIKE 'reconcile:criterion:%' ORDER BY m.rowid",
        (),
        |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
    )
    .await
    .unwrap()
}

#[test]
fn windows_read_as_people_write_them() {
    assert_eq!(within_words(14 * 86_400), "14 days");
    assert_eq!(within_words(36 * 3_600), "36 hours");
    assert_eq!(within_words(86_400), "1 day");
}

#[tokio::test]
async fn the_baseline_is_taken_at_filing_and_a_new_window_retakes_it() {
    let fx = fixture("criteria-baseline.db").await;
    let t = now();
    for (days_ago, value) in [(1, 20.0), (3, 30.0), (10, 25.0), (20, 1000.0)] {
        reading(
            &fx.db,
            fx.push,
            t - days_ago * DAY,
            Some(value),
            Some(4),
            None,
        )
        .await;
    }
    let lines = file(
        &fx,
        1,
        json!([{"metric": "m.push", "comparison": "<=", "threshold": 0, "within": "14d", "confidence": 0.8}]),
    )
    .await
    .unwrap();
    assert!(lines[0].contains("baseline 25 (3 readings"), "{lines:?}");
    let filed = one(&fx.db, "i1").await;
    assert_eq!(filed.state, CriterionState::Open);
    assert_eq!(filed.baseline.unwrap().value, Some(25.0));
    assert_eq!(filed.recipient_thread_id.as_deref(), Some("t-h"));
    assert_eq!(filed.spec.confidence, Some(0.8));

    // A new threshold asks the same question of the same evidence.
    file(&fx, 1, json!([{"metric": "m.push", "threshold": 5}]))
        .await
        .unwrap();
    let edited = one(&fx.db, "i1").await;
    assert_eq!(edited.baseline, filed.baseline);
    assert_eq!((edited.spec.threshold, edited.first_threshold), (5.0, 0.0));
    assert_eq!(edited.edit_count, 1);

    // A new window is a new question: the baseline is read again.
    file(&fx, 1, json!([{"metric": "m.push", "within": "30d"}]))
        .await
        .unwrap();
    let widened = one(&fx.db, "i1").await;
    assert_eq!(widened.baseline.unwrap().value, Some(268.75));
    assert_eq!(widened.first_within_seconds, 14 * 86_400);
    assert_eq!(widened.edit_count, 2);
    let read = section(&fx.db, "i1").await;
    assert!(read.starts_with("## Success criteria"), "{read}");
    assert!(read.contains("first filed: <= 0 within 14d"), "{read}");

    // Leaving a criterion out of a patch never withdraws it; withdraw does.
    file(
        &fx,
        1,
        json!([{"metric": "m.sql", "comparison": ">", "threshold": 1, "within": "1d"}]),
    )
    .await
    .unwrap();
    assert_eq!(criteria(&fx.db, "i1").await.len(), 2);
    file(&fx, 1, json!([{"metric": "m.sql", "withdraw": true}]))
        .await
        .unwrap();
    assert_eq!(criteria(&fx.db, "i1").await.len(), 1);
}

#[tokio::test]
async fn a_metric_not_defined_yet_waits_for_its_first_reading() {
    let fx = fixture("criteria-pending.db").await;
    let lines = file(
        &fx,
        1,
        json!([{"metric": "m.later", "comparison": "<", "threshold": 60, "within": "14d"}]),
    )
    .await
    .unwrap();
    assert!(
        lines[0].contains("metric m.later is not defined yet"),
        "{lines:?}"
    );
    assert_eq!(
        one(&fx.db, "i1").await.state,
        CriterionState::PendingBaseline
    );

    // Defined and pushed: the push's own transaction takes the baseline.
    let id = define(&fx.db, new_metric("m.later", SourceKind::Push, None)).await;
    push(&fx, id, 2489.0, None, now()).await;
    let captured = one(&fx.db, "i1").await;
    assert_eq!(captured.state, CriterionState::Open);
    assert_eq!(captured.metric_id, Some(id));
    assert_eq!(captured.baseline.unwrap().value, Some(2489.0));
}

struct MeasurementBranch;

impl crate::orchestrator::wakes::measures::MergePatch for MeasurementBranch {
    fn open_patch<'a>(
        &'a self,
        project: &'a str,
        number: i32,
    ) -> futures_util::future::BoxFuture<'a, Result<String, String>> {
        assert_eq!((project, number), ("p", 1));
        Box::pin(async {
            Ok("diff --git a/migrations/new.sql b/migrations/new.sql\n+++ b/migrations/new.sql\n@@ -0,0 +1 @@\n+CREATE TABLE feature_readings (value REAL);".into())
        })
    }

    fn patch<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Result<String, String>> {
        panic!("the issue has not merged at filing")
    }
}

async fn define_pending_measurement(fx: &Fixture) -> i64 {
    use crate::orchestrator::wakes::measures::{validate_measure_filing, APP_DB_SOURCE};
    let issue = "cairn://p/p/1";
    let sql = "SELECT count(*) FROM feature_readings";
    let deferred = validate_measure_filing(
        &fx.orch,
        APP_DB_SOURCE,
        sql,
        Some(issue),
        None,
        &Graph,
        &MeasurementBranch,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(deferred.issue_open);
    let mut metric = new_metric("m.feature", SourceKind::Sql, Some(300));
    metric.sql = Some(sql.into());
    metric.validation_issue_uri = Some(issue.into());
    metric.validation = Validation::Pending;
    let id = define(&fx.db, metric).await;
    file(
        fx,
        1,
        json!([{"metric":"m.feature","comparison":">=","threshold":1,"within":"14d"}]),
    )
    .await
    .unwrap();
    assert_eq!(
        one(&fx.db, "i1").await.state,
        CriterionState::PendingBaseline
    );
    id
}

#[tokio::test]
async fn closing_the_schema_issue_withdraws_its_criteria_and_tells_the_owner_once() {
    let fx = fixture("criteria-open-metric-close.db").await;
    let id = define_pending_measurement(&fx).await;
    crate::issues::crud::resolve(
        &fx.db,
        &FixedClock(now() / 1_000),
        "i1",
        Resolution::Closed,
        "device",
    )
    .await
    .unwrap();
    for _ in 0..2 {
        crate::orchestrator::wakes::measures::settle_closed_issue(&fx.orch, "cairn://p/p/1")
            .await
            .unwrap();
    }
    assert!(criteria(&fx.db, "i1").await.is_empty());
    let shown = section(&fx.db, "i1").await;
    assert!(
        shown.contains("withdrawn: p/1 was resolved without merging"),
        "{shown}"
    );
    let metric = fx
        .db
        .read(move |conn| Box::pin(async move { metrics_store::metric_by_id_conn(conn, id).await }))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metric.validation, Validation::Failed);
    assert_eq!(metric.next_due_at_ms, None);
    assert_eq!(fx.db.query_opt_i64(
        "SELECT COUNT(*) FROM messages WHERE content LIKE 'Metric `m.feature` will not be read:%'", (),
    ).await.unwrap(), Some(1));
}

#[tokio::test]
async fn edits_are_refused_once_the_issue_merges() {
    let fx = fixture("criteria-frozen.db").await;
    let t = now();
    reading(&fx.db, fx.push, t - DAY, Some(3.0), None, None).await;
    file(&fx, 1, push_spec("<=", 0.0)).await.unwrap();
    merge(&fx, "i1", t, FreezeInputs::default()).await;
    let frozen = one(&fx.db, "i1").await;
    assert_eq!(frozen.state, CriterionState::Judging);
    assert_eq!(frozen.start_at_ms, Some(t));
    assert_eq!(frozen.freeze.unwrap().start_kind, Some(StartKind::Merge));
    for edit in [
        json!([{"metric": "m.push", "threshold": 3}]),
        json!([{"metric": "m.push", "withdraw": true}]),
        json!([{"metric": "m.sql", "comparison": ">", "threshold": 1, "within": "1d"}]),
    ] {
        let refusal = file(&fx, 1, edit).await.unwrap_err();
        assert!(refusal.contains("froze at merge"), "{refusal}");
        assert!(
            refusal.contains("cannot change after its result is knowable"),
            "{refusal}"
        );
    }
}

fn push_spec(comparison: &str, threshold: f64) -> serde_json::Value {
    json!([{"metric": "m.push", "comparison": comparison, "threshold": threshold, "within": "14d", "starts": "merge"}])
}

/// A push criterion filed now and judged from a merge over 14 days, with
/// `readings` of `(hours after merge, value, n)` in its window. Issue 2's
/// merge is a month after issue 1's, so their windows share no reading.
async fn judged(
    fx: &Fixture,
    issue: &str,
    number: i32,
    spec: serde_json::Value,
    readings: &[(i64, Option<f64>, Option<i64>)],
) -> Criterion {
    let t = now() + i64::from(number - 1) * 30 * DAY;
    file(fx, number, spec).await.unwrap();
    merge(fx, issue, t, FreezeInputs::default()).await;
    for (hours, value, n) in readings {
        reading(&fx.db, fx.push, t + hours * 3_600_000, *value, *n, None).await;
    }
    let criterion = one(&fx.db, issue).await;
    let deadline = criterion.deadline_at_ms.unwrap();
    assert_eq!(deadline, t + 14 * DAY + JUDGE_GRACE_MS);
    let nudges = judge(&fx.db, criterion.id, deadline).await;
    // A retried judgment answers nothing again.
    assert!(judge(&fx.db, criterion.id, deadline + 1).await.is_empty());
    nudge_all(&fx.orch, nudges);
    one(&fx.db, issue).await
}

#[tokio::test]
async fn a_met_criterion_is_passive_and_a_closed_filer_is_never_woken() {
    let fx = fixture("criteria-verdicts.db").await;
    let met = judged(
        &fx,
        "i1",
        1,
        push_spec("<=", 1.0),
        &[(1, Some(0.0), None), (30, Some(2.0), None)],
    )
    .await;
    assert_eq!(met.state, CriterionState::Met);
    assert_eq!(
        (met.judged_value, met.judged_readings),
        (Some(1.0), Some(2))
    );
    let stored = messages(&fx.db).await;
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(
        (stored[0].0.as_str(), stored[0].1.as_str()),
        ("harness", "passive")
    );
    assert!(
        stored[0]
            .2
            .starts_with("p/1 criterion met: m.push averaged 1 over 14 days from "),
        "{}",
        stored[0].2
    );
    assert!(
        stored[0]
            .2
            .ends_with("(2 readings), <= 1; no baseline readings. cairn://p/p/1"),
        "{}",
        stored[0].2
    );

    // Filed by a thread that has since closed: recorded passive, never woken.
    let missed = judged(
        &fx,
        "i2",
        2,
        push_spec("<=", 0.0),
        &[(1, Some(4.0), Some(2))],
    )
    .await;
    assert_eq!(missed.state, CriterionState::Missed);
    let stored = messages(&fx.db).await;
    assert_eq!(stored.len(), 2, "{stored:?}");
    assert_eq!(
        (stored[1].0.as_str(), stored[1].1.as_str()),
        ("old", "passive")
    );
    assert!(
        stored[1].2.contains("criterion missed: m.push averaged 4"),
        "{}",
        stored[1].2
    );
    assert!(stored[1].2.contains("not <= 0"), "{}", stored[1].2);
}

#[tokio::test]
async fn a_miss_wakes_an_active_filer() {
    let fx = fixture("criteria-steer.db").await;
    let missed = judged(&fx, "i1", 1, push_spec(">=", 10.0), &[(2, Some(4.0), None)]).await;
    assert_eq!(missed.state, CriterionState::Missed);
    let stored = messages(&fx.db).await;
    assert_eq!(
        (stored[0].0.as_str(), stored[0].1.as_str()),
        ("harness", "wake")
    );
}

#[tokio::test]
async fn not_enough_data_names_its_cause_and_wakes() {
    let fx = fixture("criteria-insufficient.db").await;
    // No evidence: one failed read and one resting on no events.
    let none = judged(
        &fx,
        "i1",
        1,
        push_spec("<=", 1.0),
        &[(1, None, None), (2, Some(0.0), Some(0))],
    )
    .await;
    assert_eq!(none.state, CriterionState::Insufficient);
    assert_eq!(
        none.reason.as_deref(),
        Some("no evidence readings in the window (1 failed)")
    );
    let stored = messages(&fx.db).await;
    assert_eq!(stored[0].1, "wake", "not enough data wakes an active filer");
    assert!(
        stored[0].2.contains("answered not enough data"),
        "{}",
        stored[0].2
    );

    // min_n: three events are not five.
    let thin = judged(
        &fx,
        "i2",
        2,
        json!([{"metric": "m.push", "comparison": "<=", "threshold": 1, "within": "14d", "starts": "merge", "min_n": 5}]),
        &[(1, Some(0.0), Some(3))],
    )
    .await;
    assert_eq!(thin.state, CriterionState::Insufficient);
}

#[tokio::test]
async fn a_definition_change_or_thin_coverage_is_not_enough_data() {
    let fx = fixture("criteria-generation.db").await;
    let t = now();
    let daily = json!([{"metric": "m.sql", "comparison": "<=", "threshold": 5, "within": "14d", "starts": "merge"}]);
    file(&fx, 1, daily.clone()).await.unwrap();
    merge(&fx, "i1", t, FreezeInputs::default()).await;
    let criterion = one(&fx.db, "i1").await;
    // The window opens a cadence after the start: the first daily reading
    // still covers time before the merge, so it is skipped.
    assert_eq!(
        criterion.deadline_at_ms,
        Some(t + 15 * DAY + JUDGE_GRACE_MS)
    );
    reading(&fx.db, fx.sql, t + 1_000, Some(999.0), None, None).await;
    for day in 1..=13 {
        reading(&fx.db, fx.sql, t + day * DAY + 1_000, Some(1.0), None, None).await;
    }
    fx.db
        .execute(
            "UPDATE metrics SET generation = generation + 1 WHERE id = ?1",
            params![fx.sql],
        )
        .await
        .unwrap();
    reading(&fx.db, fx.sql, t + 14 * DAY + 1_000, Some(1.0), None, None).await;
    judge(&fx.db, criterion.id, t + 15 * DAY + JUDGE_GRACE_MS).await;
    let changed = one(&fx.db, "i1").await;
    assert_eq!(changed.state, CriterionState::Insufficient);
    assert_eq!(
        changed.reason.as_deref(),
        Some("metric definition changed during the window, generation 1 to 2")
    );

    // Five daily readings of fourteen expected: under half, not judged.
    file(&fx, 2, daily).await.unwrap();
    let later = t + 20 * DAY;
    merge(&fx, "i2", later, FreezeInputs::default()).await;
    let thin = one(&fx.db, "i2").await;
    for day in 1..=5 {
        reading(
            &fx.db,
            fx.sql,
            later + day * DAY + 1_000,
            Some(1.0),
            None,
            None,
        )
        .await;
    }
    judge(&fx.db, thin.id, thin.deadline_at_ms.unwrap()).await;
    let thin = one(&fx.db, "i2").await;
    assert_eq!(thin.state, CriterionState::Insufficient);
    assert!(
        thin.reason
            .as_deref()
            .unwrap()
            .starts_with("readings failed or were missing: 5 of 14 expected"),
        "{:?}",
        thin.reason
    );
}

const MERGE_2: &str = "5555555555555555555555555555555555555555";
const BASE_2: &str = "6666666666666666666666666666666666666666";

fn revision_inputs(merge: &str, base: &str) -> FreezeInputs {
    FreezeInputs {
        merge_commit: Some(merge.into()),
        base_commit: Some(base.into()),
        ..FreezeInputs::default()
    }
}

fn revision_spec() -> serde_json::Value {
    json!([{"metric": "m.push", "comparison": "<", "threshold": 10, "within": "7d", "starts": "revision"}])
}

#[tokio::test]
async fn a_revision_criterion_is_judged_without_a_clock() {
    let fx = fixture("criteria-revision.db").await;
    let t = now();
    // Readings at both commits before the merge: judged by the first start pass.
    reading(&fx.db, fx.push, t - 2_000, Some(14.0), None, Some(BASE)).await;
    reading(&fx.db, fx.push, t - 1_000, Some(6.0), None, Some(MERGE)).await;
    file(&fx, 1, revision_spec()).await.unwrap();
    merge(&fx, "i1", t, revision_inputs(MERGE, BASE)).await;
    let met = one(&fx.db, "i1").await;
    assert_eq!(met.state, CriterionState::Met);
    assert_eq!(met.baseline.unwrap().value, Some(14.0));
    assert!(messages(&fx.db).await[0]
        .2
        .contains("baseline 14 at the base commit"));

    // Nothing at merge: the push that brings the second commit judges it.
    file(&fx, 2, revision_spec()).await.unwrap();
    merge(&fx, "i2", t, revision_inputs(MERGE_2, BASE_2)).await;
    assert_eq!(one(&fx.db, "i2").await.state, CriterionState::AwaitingStart);
    push(&fx, fx.push, 4.0, Some(BASE_2), t + 60_000).await;
    assert_eq!(one(&fx.db, "i2").await.state, CriterionState::AwaitingStart);
    push(&fx, fx.push, 12.0, Some(MERGE_2), t + 120_000).await;
    assert_eq!(one(&fx.db, "i2").await.state, CriterionState::Missed);
}

#[tokio::test]
async fn a_revision_criterion_with_no_readings_answers_at_its_deadline() {
    let fx = fixture("criteria-revision-deadline.db").await;
    let t = now();
    file(&fx, 1, revision_spec()).await.unwrap();
    merge(&fx, "i1", t, revision_inputs(MERGE, BASE)).await;
    let waiting = one(&fx.db, "i1").await;
    assert_eq!(waiting.deadline_at_ms, Some(t + 7 * DAY));
    judge(&fx.db, waiting.id, t + 7 * DAY).await;
    let answered = one(&fx.db, "i1").await;
    assert_eq!(answered.state, CriterionState::Insufficient);
    assert!(answered
        .reason
        .unwrap()
        .starts_with("no readings at both 111111111111"));
}

fn runner_boot_inputs(boot: BootStart) -> FreezeInputs {
    FreezeInputs {
        merge_commit: Some(MERGE.into()),
        base_commit: Some(BASE.into()),
        live_at: LiveAtRead {
            kind: Some(LiveAt::RunnerBoot),
            raw: Some("runnerBoot".into()),
        },
        boot,
    }
}

fn live_spec() -> serde_json::Value {
    json!([{"metric": "m.sql", "comparison": "<=", "threshold": 0, "within": "14d"}])
}

#[tokio::test]
async fn a_runner_boot_project_starts_the_clock_at_the_containing_stamped_boot() {
    let fx = fixture("criteria-runner-boot.db").await;
    let t = now();
    file(&fx, 1, live_spec()).await.unwrap();
    merge(&fx, "i1", t, runner_boot_inputs(BootStart::NotContained)).await;
    let waiting = one(&fx.db, "i1").await;
    assert_eq!(waiting.state, CriterionState::AwaitingStart);
    assert_eq!(
        waiting.reason.as_deref(),
        Some("waiting for a build containing 111111111111 to boot")
    );
    assert_eq!(waiting.deadline_at_ms, Some(t + START_BOUND_MS));

    // A stamped boot without the merge keeps it waiting.
    let started = start_awaiting_boot(&fx.orch, Some(&boot(Some(BOOT_WITHOUT), t + DAY)), &Graph)
        .await
        .unwrap();
    assert_eq!(started, 0);
    assert_eq!(one(&fx.db, "i1").await.state, CriterionState::AwaitingStart);

    // The containing boot starts the clock at its own time, and the window
    // opens a cadence later.
    let booted = t + 2 * DAY;
    let started = start_awaiting_boot(&fx.orch, Some(&boot(Some(BOOT_WITH), booted)), &Graph)
        .await
        .unwrap();
    assert_eq!(started, 1);
    let judging = one(&fx.db, "i1").await;
    assert_eq!(judging.state, CriterionState::Judging);
    assert_eq!(judging.start_at_ms, Some(booted));
    assert_eq!(
        judging.deadline_at_ms,
        Some(booted + 15 * DAY + JUDGE_GRACE_MS)
    );
    let read = section(&fx.db, "i1").await;
    assert!(
        read.contains("within 14d from live (runner boot)"),
        "{read}"
    );
}

#[tokio::test]
async fn an_unstamped_boot_keeps_waiting_and_says_why_to_the_end() {
    let fx = fixture("criteria-unstamped.db").await;
    let t = now();
    file(&fx, 1, live_spec()).await.unwrap();
    merge(&fx, "i1", t, runner_boot_inputs(BootStart::Unstamped)).await;
    start_awaiting_boot(&fx.orch, Some(&boot(None, t + DAY)), &Graph)
        .await
        .unwrap();
    let waiting = one(&fx.db, "i1").await;
    assert_eq!(waiting.state, CriterionState::AwaitingStart);
    assert_eq!(waiting.reason, Some(unstamped_build_wait()));
    let read = section(&fx.db, "i1").await;
    assert!(
        read.contains(&format!("waiting: {}", unstamped_build_wait())),
        "{read}"
    );

    judge(&fx.db, waiting.id, t + START_BOUND_MS).await;
    let answered = one(&fx.db, "i1").await;
    assert_eq!(answered.state, CriterionState::Insufficient);
    let reason = answered.reason.unwrap();
    assert!(reason.starts_with(UNSTAMPED_BUILD_CAUSE), "{reason}");
    assert!(reason.contains(STAMPED_BOOT_SOURCE), "{reason}");
}

/// A boot answers only for its own process's databases: a dev instance runs
/// against its own home and database, so its boot reaches none of another
/// runner's criteria however its build relates to their merge.
#[tokio::test]
async fn a_boot_starts_only_its_own_runners_criteria() {
    let production = fixture("criteria-boot-production.db").await;
    let dev = fixture("criteria-boot-dev.db").await;
    let t = now();
    file(&production, 1, live_spec()).await.unwrap();
    merge(
        &production,
        "i1",
        t,
        runner_boot_inputs(BootStart::NotContained),
    )
    .await;
    let started = start_awaiting_boot(&dev.orch, Some(&boot(Some(BOOT_WITH), t + DAY)), &Graph)
        .await
        .unwrap();
    assert_eq!(started, 0);
    assert_eq!(
        one(&production.db, "i1").await.state,
        CriterionState::AwaitingStart
    );
}

#[tokio::test]
async fn a_live_at_this_build_cannot_read_never_starts_the_clock() {
    let fx = fixture("criteria-live-at.db").await;
    let t = now();
    file(&fx, 1, live_spec()).await.unwrap();
    let unknown = FreezeInputs {
        live_at: LiveAtRead {
            kind: None,
            raw: Some("`liveAt` is `releaseTag`, which this build does not know".into()),
        },
        ..FreezeInputs::default()
    };
    merge(&fx, "i1", t, unknown).await;
    let waiting = one(&fx.db, "i1").await;
    assert_eq!(waiting.state, CriterionState::AwaitingStart);
    assert_eq!(waiting.start_at_ms, None);
    assert_eq!(
        waiting.freeze.as_ref().unwrap().live_at_raw.as_deref(),
        Some("`liveAt` is `releaseTag`, which this build does not know")
    );
    judge(&fx.db, waiting.id, t + START_BOUND_MS).await;
    let answered = one(&fx.db, "i1").await;
    assert_eq!(answered.state, CriterionState::Insufficient);
    assert!(answered.reason.unwrap().contains("releaseTag"));

    // No `liveAt`: the clock starts at merge.
    file(&fx, 2, live_spec()).await.unwrap();
    merge(&fx, "i2", t, FreezeInputs::default()).await;
    let started = one(&fx.db, "i2").await;
    assert_eq!(started.state, CriterionState::Judging);
    assert_eq!(started.freeze.unwrap().start_kind, Some(StartKind::Merge));
}

/// A tree that answers per commit, so the read can be shown to come from
/// the revision it names.
struct Trees(Vec<(&'static str, &'static str)>);

impl crate::config::project_source::TreeReader for Trees {
    fn file_at(&self, commit: &str, _rel_path: &str) -> Result<Option<Vec<u8>>, String> {
        self.0
            .iter()
            .find(|(at, _)| *at == commit)
            .map(|(_, text)| Some(text.as_bytes().to_vec()))
            .ok_or_else(|| format!("no commit {commit}"))
    }
}

#[test]
fn live_at_is_read_at_the_named_revision_and_tolerantly() {
    let checkout = tempfile::tempdir().unwrap();
    let source = crate::config::project_source::ProjectConfigSource::InTree {
        checkout: checkout.path(),
    };
    // The branch adds the key; the target before the merge has none.
    let trees = Trees(vec![
        (BASE, "setupCommands: []\n"),
        (MERGE, "liveAt: runnerBoot\n"),
        (
            BOOT_WITH,
            "liveAt: releaseTag\nsetupCommands: [\"bun install\"]\n",
        ),
        (BOOT_WITHOUT, "liveAt: [\n"),
    ]);
    assert_eq!(
        live_at_at(&source, &trees, Some(BASE)),
        LiveAtRead::default()
    );
    assert_eq!(
        live_at_at(&source, &trees, Some(MERGE)),
        LiveAtRead {
            kind: Some(LiveAt::RunnerBoot),
            raw: Some("runnerBoot".into())
        }
    );
    let unknown = live_at_at(&source, &trees, Some(BOOT_WITH));
    assert_eq!(unknown.kind, None);
    assert_eq!(
        unknown.raw.as_deref(),
        Some("`liveAt` is `releaseTag`, which this build does not know")
    );
    // The rest of a file naming an unknown value still loads.
    let (settings, _) = crate::config::project_settings::parse_project_settings(
        "liveAt: releaseTag\nsetupCommands: [\"bun install\"]\n",
    )
    .unwrap();
    assert_eq!(
        settings.setup_commands,
        Some(vec!["bun install".to_string()])
    );
    let unreadable = live_at_at(&source, &trees, Some(BOOT_WITHOUT));
    assert_eq!(unreadable.kind, None);
    assert!(
        unreadable
            .raw
            .as_deref()
            .unwrap()
            .starts_with("config unreadable at 444444444444"),
        "{unreadable:?}"
    );
}

#[tokio::test]
async fn a_metric_never_defined_is_dropped_at_merge_and_its_filer_told() {
    let fx = fixture("criteria-undefined.db").await;
    let t = now();
    file(
        &fx,
        1,
        json!([{"metric": "m.never", "comparison": "<", "threshold": 1, "within": "1d"}]),
    )
    .await
    .unwrap();
    // Defined but never read: judged anyway, with the record saying so.
    file(&fx, 1, json!([{"metric": "m.sql", "comparison": "<", "threshold": 1, "within": "1d", "starts": "merge"}]))
        .await
        .unwrap();
    merge(&fx, "i1", t, FreezeInputs::default()).await;
    let all = criteria(&fx.db, "i1").await;
    let never = all.iter().find(|c| c.metric_name == "m.never").unwrap();
    assert_eq!(never.state, CriterionState::Dropped);
    assert_eq!(
        never.reason.as_deref(),
        Some("metric m.never was never defined before merge")
    );
    let unread = all.iter().find(|c| c.metric_name == "m.sql").unwrap();
    assert_eq!(unread.state, CriterionState::Judging);
    assert_eq!(unread.baseline.unwrap().readings, 0);
    let stored = messages(&fx.db).await;
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0].1, "wake");
    assert!(
        stored[0]
            .2
            .starts_with("p/1 criterion dropped: metric m.never was never defined before merge"),
        "{}",
        stored[0].2
    );
}

#[tokio::test]
async fn a_close_or_done_drops_quietly_and_a_reopen_revives_nothing() {
    let fx = fixture("criteria-closed.db").await;
    for (issue, number, resolution, reason) in [
        ("i1", 1, Resolution::Closed, "issue closed without merging"),
        ("i2", 2, Resolution::Done, "resolved done without a merge"),
    ] {
        file(&fx, number, push_spec("<", 1.0)).await.unwrap();
        crate::issues::crud::resolve(
            &fx.db,
            &FixedClock(now() / 1_000),
            issue,
            resolution,
            "device",
        )
        .await
        .unwrap();
        let dropped = one(&fx.db, issue).await;
        assert_eq!(dropped.state, CriterionState::Dropped);
        assert_eq!(dropped.reason.as_deref(), Some(reason));
    }
    assert!(
        messages(&fx.db).await.is_empty(),
        "a drop on close sends nothing"
    );
    crate::issues::crud::unresolve(&fx.db, &FixedClock(now() / 1_000), "i1")
        .await
        .unwrap();
    assert_eq!(one(&fx.db, "i1").await.state, CriterionState::Dropped);
    // Reopened, it takes new criteria, but the dropped one stays the record.
    file(
        &fx,
        1,
        json!([{"metric": "m.sql", "comparison": ">", "threshold": 1, "within": "1d"}]),
    )
    .await
    .unwrap();
    let refusal = file(&fx, 1, push_spec("<", 2.0)).await.unwrap_err();
    assert!(refusal.contains("is dropped"), "{refusal}");
}

#[test]
fn the_criterion_gate_reads_verdicts_and_forecloses() {
    use crate::execution::gates::vocabulary::criterion_outcome_for_tests as outcome_of;
    use crate::execution::gates::vocabulary::GateOutcome as G;
    use CriterionState as S;
    let outcome = |clause: &str, states: &[S]| outcome_of(clause, states, false);
    assert_eq!(outcome("met", &[S::Met, S::Met]), (G::Satisfied, false));
    assert_eq!(
        outcome("met", &[S::Met, S::Judging]),
        (G::NoEvidence, false)
    );
    assert_eq!(
        outcome("met", &[S::Met, S::Insufficient]),
        (G::Refuted, true)
    );
    assert_eq!(outcome("met", &[S::Met, S::Dropped]), (G::Refuted, true));
    assert_eq!(
        outcome("missed", &[S::Met, S::Missed]),
        (G::Satisfied, false)
    );
    assert_eq!(
        outcome("missed", &[S::Met, S::Judging]),
        (G::NoEvidence, false)
    );
    assert_eq!(
        outcome("missed", &[S::Met, S::Insufficient]),
        (G::Refuted, true)
    );
    assert_eq!(
        outcome("answered", &[S::Met, S::Insufficient, S::Dropped]),
        (G::Satisfied, false)
    );
    assert_eq!(
        outcome("answered", &[S::Met, S::Open]),
        (G::NoEvidence, false)
    );
    assert_eq!(
        outcome("answered", &[S::Dropped, S::Dropped]),
        (G::Refuted, true)
    );
    assert_eq!(outcome("answered", &[]), (G::NoEvidence, false));
    assert_eq!(
        outcome_of("answered", &[], true),
        (G::Refuted, true),
        "a resolved issue takes no new criterion"
    );
}

#[tokio::test]
async fn the_criterion_gate_validates_and_resolves_against_the_issue() {
    use crate::execution::gates::vocabulary::{GateContext, GateOutcome, GateVocabulary};
    let fx = fixture("criteria-gate.db").await;
    let vocabulary = GateVocabulary::default();
    let clause = |value: serde_json::Value| -> crate::routes::TriggerClause {
        serde_json::from_value(value).unwrap()
    };
    assert!(vocabulary
        .validate(&clause(
            json!({"fact": "criterion", "issue": "cairn://p/p/1", "outcome": "met"})
        ))
        .is_ok());
    let refusal = vocabulary
        .validate(&clause(
            json!({"fact": "criterion", "issue": "cairn://p/p/1", "outcome": "won"}),
        ))
        .unwrap_err();
    assert!(refusal.contains("met, missed, answered"), "{refusal}");

    let missed = judged(&fx, "i1", 1, push_spec("<=", 0.0), &[(1, Some(4.0), None)]).await;
    assert_eq!(missed.state, CriterionState::Missed);
    let ctx = GateContext::new(&fx.orch, now() / 1_000);
    let with_metric = clause(
        json!({"fact": "criterion", "issue": "cairn://p/p/1", "metric": "m.push", "outcome": "missed"}),
    );
    assert_eq!(
        vocabulary.resolve(&ctx, &with_metric).await.unwrap(),
        GateOutcome::Satisfied
    );
    let met = clause(json!({"fact": "criterion", "issue": "cairn://p/p/1", "outcome": "met"}));
    assert_eq!(
        vocabulary.resolve(&ctx, &met).await.unwrap(),
        GateOutcome::Refuted
    );
    assert!(vocabulary.foreclosed(&ctx, &met).await.unwrap().is_some());
    let other_metric = clause(
        json!({"fact": "criterion", "issue": "cairn://p/p/1", "metric": "m.sql", "outcome": "answered"}),
    );
    assert_eq!(
        vocabulary
            .foreclosed(&ctx, &other_metric)
            .await
            .unwrap()
            .as_deref(),
        Some("cairn://p/p/1 (criterion on m.sql) carries no success criterion, and a resolved issue takes none")
    );
}

#[tokio::test]
async fn a_revision_start_on_an_sql_metric_and_an_incomplete_new_criterion_are_refused() {
    let fx = fixture("criteria-refusals.db").await;
    let refusal = file(&fx, 1, json!([{"metric": "m.sql", "comparison": "<", "threshold": 1, "within": "1d", "starts": "revision"}]))
        .await
        .unwrap_err();
    assert!(refusal.contains("never carries a revision"), "{refusal}");
    let refusal = file(&fx, 1, json!([{"metric": "m.push", "threshold": 1}]))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("a new criterion needs comparison, threshold and within"),
        "{refusal}"
    );
    let parsed = payload::parse_success(&json!([{"metric": "m.push", "withdraw": true}])).unwrap();
    let refusal = precheck_create(&fx.orch, "p", &parsed.value)
        .await
        .unwrap_err();
    assert!(
        refusal.contains("a new issue has no criterion"),
        "{refusal}"
    );
    assert!(criteria(&fx.db, "i1").await.is_empty());
}

/// A definition edit inside the window answers not enough data even when no
/// reading is taken under it: a new cadence would otherwise move the window
/// and the coverage it is held to.
#[tokio::test]
async fn a_cadence_edit_with_no_later_reading_is_not_enough_data() {
    let fx = fixture("criteria-cadence-edit.db").await;
    let t = now();
    file(&fx, 1, json!([{"metric": "m.sql", "comparison": "<=", "threshold": 5, "within": "14d", "starts": "merge"}]))
        .await
        .unwrap();
    merge(&fx, "i1", t, FreezeInputs::default()).await;
    for day in 1..=14 {
        reading(&fx.db, fx.sql, t + day * DAY + 1_000, Some(1.0), None, None).await;
    }
    fx.db
        .execute(
            "UPDATE metrics SET cadence_seconds = 604800, generation = generation + 1 WHERE id = ?1",
            params![fx.sql],
        )
        .await
        .unwrap();
    let criterion = one(&fx.db, "i1").await;
    judge(&fx.db, criterion.id, criterion.deadline_at_ms.unwrap()).await;
    let answered = one(&fx.db, "i1").await;
    assert_eq!(answered.state, CriterionState::Insufficient);
    assert_eq!(
        answered.reason.as_deref(),
        Some("metric definition changed during the window, generation 1 to 2")
    );
}

/// A patch whose later criterion is refused leaves its earlier ones as they
/// were: no threshold moves and no edit is counted.
#[tokio::test]
async fn a_refused_patch_changes_no_criterion() {
    let fx = fixture("criteria-atomic.db").await;
    file(&fx, 1, push_spec("<=", 0.0)).await.unwrap();
    for later in [
        json!({"metric": "m.nothing", "withdraw": true}),
        json!({"metric": "m.sql", "threshold": 1}),
    ] {
        let refusal = file(&fx, 1, json!([{"metric": "m.push", "threshold": 5}, later]))
            .await
            .unwrap_err();
        assert!(!refusal.is_empty());
        let kept = one(&fx.db, "i1").await;
        assert_eq!((kept.spec.threshold, kept.edit_count), (0.0, 0));
    }
}

async fn wait_until<F: std::future::Future<Output = bool>>(mut check: impl FnMut() -> F) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !check().await {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the condition held within 10 s");
}

/// The write that settles a merge reads only the database: a `merge` start
/// judges at once, and a `live` start is left for the scheduler, with no base
/// commit, no `liveAt` and no start kind recorded.
#[tokio::test]
async fn resolving_a_merge_reads_no_store() {
    let fx = fixture("criteria-no-store.db").await;
    file(&fx, 1, push_spec("<=", 0.0)).await.unwrap();
    file(&fx, 1, live_spec()).await.unwrap();
    fx.db
        .execute(
            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
               target_branch, status, opened_at, updated_at, merged_at, merged_commit)
             VALUES ('mr', 'job', 'p', 'i1', 'pr', 'branch', 'main', 'merged', 1, 1, 1, ?1)",
            params![MERGE],
        )
        .await
        .unwrap();
    crate::issues::status::resolve_terminal(
        &fx.orch,
        &fx.db,
        "i1",
        Resolution::Merged,
        crate::issues::status::StopFailure::Refuses,
    )
    .await
    .unwrap();
    let all = criteria(&fx.db, "i1").await;
    let merge = all.iter().find(|c| c.metric_name == "m.push").unwrap();
    assert_eq!(merge.state, CriterionState::Judging);
    let live = all.iter().find(|c| c.metric_name == "m.sql").unwrap();
    assert_eq!(live.state, CriterionState::AwaitingStart);
    assert_eq!(live.reason.as_deref(), Some(START_PENDING));
    let freeze = live.freeze.clone().unwrap();
    assert_eq!(freeze.merge_commit.as_deref(), Some(MERGE));
    assert_eq!(
        (freeze.base_commit, freeze.live_at_raw, freeze.start_kind),
        (None, None, None)
    );

    // The scheduler's pass resolves it afterwards: no `liveAt`, so merge.
    let resolved = resolve_pending_starts(
        &fx.orch,
        &Answer(StartInputs {
            base_commit: Some(BASE.into()),
            ..StartInputs::default()
        }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(resolved, 1);
    let live = criteria(&fx.db, "i1")
        .await
        .into_iter()
        .find(|c| c.metric_name == "m.sql")
        .unwrap();
    assert_eq!(live.state, CriterionState::Judging);
    assert_eq!(live.start_at_ms, Some(merge.start_at_ms.unwrap()));
    assert_eq!(live.freeze.unwrap().base_commit.as_deref(), Some(BASE));
}

/// A store that fails leaves the start waiting with why, moves the next due
/// time a back-off later, and answers on a later pass.
#[tokio::test]
async fn a_failed_start_read_backs_off_and_resolves_later() {
    let fx = fixture("criteria-start-retry.db").await;
    let t = now();
    file(&fx, 1, live_spec()).await.unwrap();
    resolve_only(&fx, "i1", t, Some(MERGE)).await;
    let before = now();
    assert!(
        next_criterion_due(&fx.orch, before).await.unwrap() <= before,
        "a pending start is due"
    );

    let flaky = Flaky(std::sync::atomic::AtomicUsize::new(0));
    let resolved = resolve_pending_starts(&fx.orch, &flaky, std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(resolved, 0);
    let waiting = one(&fx.db, "i1").await;
    assert_eq!(waiting.state, CriterionState::AwaitingStart);
    assert_eq!(
        waiting.reason.as_deref(),
        Some("start not yet resolved: the store is unreadable; asked again in a minute")
    );
    let after = now();
    let due = next_criterion_due(&fx.orch, after).await.unwrap();
    assert!(
        due > after + 30_000,
        "the due time moved a back-off forward: {due} vs {after}"
    );
    assert!(!kick_start_resolution(
        &fx.orch,
        Arc::new(Never),
        std::time::Duration::from_millis(50),
        after
    ));

    let resolved = resolve_pending_starts(&fx.orch, &flaky, std::time::Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(resolved, 1);
    assert_eq!(one(&fx.db, "i1").await.state, CriterionState::Judging);
}

/// A store that never answers holds one resolver, never two, and never the
/// scheduler: the criteria pass and the metrics admission both return while
/// it hangs, and the row says the store did not answer.
#[tokio::test]
async fn a_store_that_never_answers_holds_one_resolver_and_not_the_loop() {
    let fx = fixture("criteria-never.db").await;
    let t = now();
    file(&fx, 1, live_spec()).await.unwrap();
    resolve_only(&fx, "i1", t, Some(MERGE)).await;
    let bound = std::time::Duration::from_millis(50);
    let passed = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fire_due_criteria_with(&fx.orch, now(), Arc::new(Never), bound),
    )
    .await
    .expect("the criteria pass never waits on the store");
    assert!(passed);
    assert!(resolver_in_flight());
    assert!(
        !kick_start_resolution(&fx.orch, Arc::new(Never), bound, now()),
        "a second resolver never starts while one is in flight"
    );
    // The loop's other work still runs: the daily SQL metric is admitted.
    let admission = crate::orchestrator::wakes::metrics::admit(&fx.db, now())
        .await
        .unwrap();
    assert!(!admission.started.is_empty(), "{admission:?}");
    let attempts = fx
        .db
        .query_opt_i64("SELECT COUNT(*) FROM metric_readings", ())
        .await
        .unwrap()
        .unwrap_or(0);
    assert!(
        attempts >= 1,
        "the metric was admitted while the resolver hung"
    );
    let db = fx.db.clone();
    wait_until(|| {
        let db = db.clone();
        async move {
            one(&db, "i1")
                .await
                .reason
                .is_some_and(|reason| reason.contains("did not answer within"))
        }
    })
    .await;
    assert!(resolver_in_flight(), "held until the read itself returns");
    let later = now();
    assert!(
        next_criterion_due(&fx.orch, later).await.unwrap() > later,
        "an in-flight resolver makes nothing due now"
    );
}

/// A metric's generation moves only when what is read changes, and only that
/// patch warns the criteria judging it.
#[tokio::test]
async fn only_a_change_to_what_is_read_starts_a_new_generation() {
    use crate::orchestrator::wakes::metrics::payload::{AlertSpec, Patch};
    use crate::orchestrator::wakes::metrics::{patch_metric, Actor, ItemPatch};
    let fx = fixture("criteria-generation-edit.db").await;
    file(&fx, 1, json!([{"metric": "m.sql", "comparison": "<=", "threshold": 5, "within": "14d", "starts": "merge"}]))
        .await
        .unwrap();
    merge(&fx, "i1", now(), FreezeInputs::default()).await;
    let request = crate::callback::types::McpCallbackRequest::default();
    let generation = |db: Arc<LocalDb>| async move {
        db.query_opt_i64("SELECT generation FROM metrics WHERE name = 'm.sql'", ())
            .await
            .unwrap()
            .unwrap()
    };
    let alert = ItemPatch::Change(Patch {
        alert: Some(Some(AlertSpec {
            comparison: cairn_db::storage::metrics::AlertOp::Gt,
            threshold: 9.0,
            consecutive: 1,
            recipients: None,
        })),
        unit: Some(Some("events".into())),
        ..Patch::default()
    });
    let reply = patch_metric(
        &fx.orch,
        &request,
        "p",
        "m.sql",
        &Actor::Operator,
        alert,
        false,
    )
    .await
    .unwrap();
    assert!(!reply.contains("not enough data"), "{reply}");
    assert_eq!(generation(fx.db.clone()).await, 1);

    let cadence = ItemPatch::Change(Patch {
        cadence_seconds: Some(3_600),
        ..Patch::default()
    });
    let reply = patch_metric(
        &fx.orch,
        &request,
        "p",
        "m.sql",
        &Actor::Operator,
        cadence,
        false,
    )
    .await
    .unwrap();
    assert!(
        reply.contains(
            "1 criterion judging this metric will now answer not enough data: this change starts a new definition generation inside their window."
        ),
        "{reply}"
    );
    assert_eq!(generation(fx.db.clone()).await, 2);
}
