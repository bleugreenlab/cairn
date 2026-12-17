//! Tests for tenet evidence: hooks, evaluation, and the contradiction wake.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};

use super::events::{self, NewEvent, PendingEvent};
use super::wake::{self, decayed};
use super::worker::{self, EvidenceDeps, Processed, RefusalInputs, RefusalSignal, RefusalWatch};
use super::*;
use crate::embeddings::{EmbedFailure as Outcome, Embedded, Purpose, VectorKey};
use crate::issues::crud;
use crate::models::decision::{
    choice_confidence, Decision, DecisionAnswer, DecisionNode, DecisionQuestion, MeasuredBy,
    OptionProbability, QuestionKind,
};
use crate::orchestrator::DecisionFailure;
use crate::transitions::Resolution;
use cairn_core_base::services::testing::CapturingEmitter;
use cairn_core_base::services::{Clock, EventEmitter};
use cairn_core_base::storage::{LocalDb, RowExt};

const A: &str = "device-a";
const B: &str = "device-b";
const DAY: i64 = 86_400;

struct FixedClock(i64);

impl Clock for FixedClock {
    fn now(&self) -> i64 {
        self.0
    }
    fn now_u64(&self) -> u64 {
        self.0 as u64
    }
}

async fn fixture(name: &str) -> Arc<LocalDb> {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
         INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('t-design', 'p', 'design', 'active', 'none', 1, 1);
         INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('t-other', 'p', 'other', 'active', 'none', 1, 1);
         INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
           VALUES ('j-design', 't-design', 'p', 'thread', 'thread', 'idle', 1, 1, 'thread');
         INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
           VALUES ('run-design', 'p', 'j-design', 'live', 1, 1);
         INSERT INTO issues (id, project_id, number, title, description, status, created_at, updated_at)
           VALUES ('i', 'p', 7, 'Move uploads', 'Uploads go straight to S3 now.', 'active', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('i2', 'p', 8, 'Other work', 'active', 1, 1);",
    )
    .await
    .unwrap();
    Arc::new(db)
}

/// Insert an approved tenet proposed by `thread`, returning its id.
async fn approve(db: &LocalDb, number: i64, thread: &str, statement: &str) -> String {
    let id = format!("tenet-{number}");
    db.execute(
        "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement,
             status, verdict, answer_source, answered_at, origin,
             proposer_principal_json, created_at, updated_at)
         VALUES (?1, 'p', ?2, ?3, ?4, 'approved', 'yes', 'device', ?5, 'standing',
             '{\"kind\":\"agent\",\"node\":\"cairn://p/prj/design\",\"run_id\":null}', 1, 1)",
        // Approved before any test event (created at 1 or later).
        cairn_db::turso::params![id.as_str(), number, thread, statement, number - 1_000],
    )
    .await
    .unwrap();
    id
}

async fn add_event(db: &LocalDb, key: &str, owner: &str, text: &str) -> PendingEvent {
    insert_event(
        db,
        NewEvent {
            project_id: "p".into(),
            source_uri: format!("cairn://p/prj/{key}"),
            source_kind: events::KIND_ISSUE,
            dedupe_key: format!("test:{key}"),
            issue_id: None,
            owner_device_id: owner.into(),
            text: text.into(),
            created_at: 1,
        },
    )
    .await
}

async fn insert_event(db: &LocalDb, event: NewEvent) -> PendingEvent {
    let inserted = event.clone();
    db.write(move |conn| {
        let event = inserted.clone();
        Box::pin(async move { events::insert_event_conn(conn, &event).await })
    })
    .await
    .unwrap();
    PendingEvent {
        id: event.id(),
        project_id: event.project_id,
        source_uri: event.source_uri,
        source_kind: event.source_kind.to_string(),
        issue_id: event.issue_id,
        owner_device_id: event.owner_device_id,
        text: event.text,
        created_at: event.created_at,
        attempts: 0,
        first_attempted_at: None,
    }
}

async fn evaluated_at(db: &LocalDb, id: &str) -> Option<i64> {
    db.query_one(
        "SELECT evaluated_at FROM tenet_evidence_events WHERE id = ?1",
        (id.to_string(),),
        |row| row.opt_i64(0),
    )
    .await
    .unwrap()
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

async fn event_row(db: &LocalDb, id: &str) -> (String, i64, i64, Option<String>) {
    db.query_one(
        "SELECT state, attempts, next_attempt_at, last_error FROM tenet_evidence_events WHERE id = ?1",
        (id.to_string(),),
        |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?, row.opt_text(3)?)),
    )
    .await
    .unwrap()
}

#[derive(Clone, Copy)]
enum EmbedFailure {
    /// No credential on this device.
    NoToken,
    /// The gate is closed after an earlier failure.
    Paused,
    /// The provider failed.
    Gateway,
    /// The request itself was refused.
    Refused,
}

/// One decision the worker asked for.
#[derive(Debug, Clone)]
struct JudgeCall {
    project_id: String,
    questions: Vec<DecisionQuestion>,
    input: String,
}

/// Records every outside call. Texts embed to the vector of the first
/// registered needle they contain, or to an axis nothing else uses.
///
/// The judge answers from `verdicts`, a list of `{tenet, verdict,
/// probability}` entries where `tenet` is the 1-based position of the
/// question asked. An entry may add `measuredBy` (default `logprobs`),
/// `refused: true`, or `noProbabilities: true`. With `judge_failure` set the
/// judge fails that way instead.
struct Fake {
    device: String,
    now: AtomicI64,
    dbs: Vec<Arc<LocalDb>>,
    needles: Vec<(String, Vec<f32>)>,
    failures: Mutex<HashMap<usize, EmbedFailure>>,
    embed_calls: Mutex<Vec<(Vec<String>, Purpose)>>,
    verdicts: Mutex<Value>,
    judge_failure: Mutex<Option<DecisionFailure>>,
    judge_calls: Mutex<Vec<JudgeCall>>,
    nudges: Mutex<Vec<String>>,
    emitter: CapturingEmitter,
    /// Seconds the clock moves while the judge is out.
    judge_advance: AtomicI64,
    /// Another runner whose sweep runs while the judge is out.
    during_judge: Mutex<Option<Arc<Fake>>>,
    /// What the decision model setting and the catalog read as now.
    inputs: Mutex<String>,
    /// What `merge_digest` answers, and the commits it was asked about.
    digest: Mutex<Result<Option<digest::MergeDigest>, String>>,
    digest_calls: Mutex<Vec<String>>,
}

impl Fake {
    fn new(device: &str, now: i64, db: &Arc<LocalDb>) -> Self {
        Self {
            device: device.into(),
            now: AtomicI64::new(now),
            dbs: vec![db.clone()],
            needles: Vec::new(),
            failures: Mutex::new(HashMap::new()),
            embed_calls: Mutex::new(Vec::new()),
            verdicts: Mutex::new(json!([])),
            judge_failure: Mutex::new(None),
            judge_calls: Mutex::new(Vec::new()),
            nudges: Mutex::new(Vec::new()),
            emitter: CapturingEmitter::new(),
            judge_advance: AtomicI64::new(0),
            during_judge: Mutex::new(None),
            inputs: Mutex::new("decisionModel=None; decide=".into()),
            digest: Mutex::new(Ok(None)),
            digest_calls: Mutex::new(Vec::new()),
        }
    }

    fn set_digest(&self, digest: Result<Option<digest::MergeDigest>, String>) {
        *self.digest.lock().unwrap() = digest;
    }

    fn set_inputs(&self, inputs: &str) {
        *self.inputs.lock().unwrap() = inputs.into();
    }

    fn needle(mut self, needle: &str, vector: &[f32]) -> Self {
        self.needles.push((needle.into(), vector.to_vec()));
        self
    }

    fn as_device(&self, device: &str) -> Self {
        let mut other = Fake::new(device, self.now.load(Ordering::SeqCst), &self.dbs[0]);
        other.needles = self.needles.clone();
        *other.verdicts.lock().unwrap() = self.verdicts.lock().unwrap().clone();
        other
    }

    fn set_verdicts(&self, verdicts: Value) {
        *self.verdicts.lock().unwrap() = verdicts;
    }

    fn fail_judge(&self, failure: DecisionFailure) {
        *self.judge_failure.lock().unwrap() = Some(failure);
    }

    fn fail_call(&self, index: usize, failure: EmbedFailure) {
        self.failures.lock().unwrap().insert(index, failure);
    }

    fn embeds(&self) -> usize {
        self.embed_calls.lock().unwrap().len()
    }

    fn judges(&self) -> Vec<JudgeCall> {
        self.judge_calls.lock().unwrap().clone()
    }

    fn vector(&self, text: &str) -> Vec<f32> {
        self.needles
            .iter()
            .find(|(needle, _)| text.contains(needle.as_str()))
            .map(|(_, vector)| vector.clone())
            .unwrap_or_else(|| vec![0.0, 0.0, 0.0, 1.0])
    }
}

#[async_trait]
impl EvidenceDeps for Fake {
    fn this_device(&self) -> String {
        self.device.clone()
    }
    fn now(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }
    async fn dbs(&self) -> Vec<Arc<LocalDb>> {
        self.dbs.clone()
    }
    async fn embed(&self, purpose: Purpose, texts: Vec<String>) -> Result<Embedded, Outcome> {
        let index = {
            let mut calls = self.embed_calls.lock().unwrap();
            calls.push((texts.clone(), purpose));
            calls.len() - 1
        };
        match self.failures.lock().unwrap().get(&index) {
            Some(EmbedFailure::NoToken) => return Err(Outcome::Unconfigured),
            Some(EmbedFailure::Paused) => {
                return Err(Outcome::Paused {
                    retry_at: std::time::SystemTime::now(),
                })
            }
            Some(EmbedFailure::Gateway) => {
                return Err(Outcome::Failed("embed gateway returned 503".into()))
            }
            Some(EmbedFailure::Refused) => return Err(Outcome::Rejected("text 0 is empty".into())),
            None => {}
        }
        Ok(Embedded {
            vectors: texts.iter().map(|text| self.vector(text)).collect(),
            model: "fake-embed".into(),
            dims: 4,
        })
    }
    fn vector_key(&self) -> Option<VectorKey> {
        Some(VectorKey {
            model: "fake-embed".into(),
            dims: Some(4),
        })
    }
    async fn judge(
        &self,
        project_id: &str,
        decision: &DecisionNode,
        input: &str,
    ) -> Result<Decision, DecisionFailure> {
        self.judge_calls.lock().unwrap().push(JudgeCall {
            project_id: project_id.into(),
            questions: decision.questions.clone(),
            input: input.into(),
        });
        let other = self.during_judge.lock().unwrap().take();
        if let Some(other) = other {
            wake::recheck_contradictions(other.as_ref()).await;
        }
        self.now
            .fetch_add(self.judge_advance.load(Ordering::SeqCst), Ordering::SeqCst);
        if let Some(failure) = self.judge_failure.lock().unwrap().clone() {
            return Err(failure);
        }
        let verdicts = self.verdicts.lock().unwrap().clone();
        Ok(Decision {
            provider: "custom:fake".into(),
            model: "fake-decider".into(),
            answers: fake_answers(&decision.questions, &verdicts),
            prompt_tokens: None,
            usage: Default::default(),
        })
    }
    async fn decision_inputs(&self, _project_id: &str) -> Result<String, String> {
        Ok(self.inputs.lock().unwrap().clone())
    }
    async fn merge_digest(
        &self,
        _project_id: &str,
        commit: &str,
        _anchors: &std::collections::HashSet<String>,
    ) -> Result<Option<digest::MergeDigest>, String> {
        self.digest_calls.lock().unwrap().push(commit.into());
        self.digest.lock().unwrap().clone()
    }
    fn nudge(&self, job_id: &str) {
        self.nudges.lock().unwrap().push(job_id.into());
    }
    fn emitter(&self) -> &dyn EventEmitter {
        &self.emitter
    }
}

/// The answers a decision provider would give for `verdicts` (see [`Fake`]).
/// The probability not on the pick is split evenly over the other options, so
/// an answer's `confidence` differs from its pick's probability, as a real
/// three-option choice's does.
fn fake_answers(questions: &[DecisionQuestion], verdicts: &Value) -> Vec<DecisionAnswer> {
    let mut answers = Vec::new();
    for entry in verdicts.as_array().cloned().unwrap_or_default() {
        let position = entry["tenet"].as_u64().unwrap() as usize;
        let Some(question) = questions.get(position - 1) else {
            continue;
        };
        let measured_by = match entry["measuredBy"].as_str() {
            Some("native") => MeasuredBy::Native,
            _ => MeasuredBy::Logprobs,
        };
        if entry["refused"].as_bool() == Some(true) {
            answers.push(DecisionAnswer::Refusal {
                name: question.name.clone(),
                measured_by,
                reason: Some("policy".into()),
            });
            continue;
        }
        let pick = entry["verdict"].as_str().unwrap().to_string();
        let probability = entry["probability"].as_f64().unwrap();
        let values = question.answer_values();
        let rest = (1.0 - probability) / (values.len() - 1) as f64;
        let probabilities = if entry["noProbabilities"].as_bool() == Some(true) {
            Vec::new()
        } else {
            values
                .iter()
                .map(|value| OptionProbability {
                    value: value.to_string(),
                    probability: if *value == pick { probability } else { rest },
                })
                .collect()
        };
        answers.push(DecisionAnswer::Choice {
            name: question.name.clone(),
            measured_by,
            pick,
            confidence: Some(choice_confidence(probability, values.len())),
            probabilities,
        });
    }
    answers
}

// ── Hooks ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_resolution_inserts_one_event_per_resolution_generation() {
    let db = fixture("evidence-hook-dedupe.db").await;
    crud::resolve(&db, &FixedClock(500), "i", Resolution::Closed, A)
        .await
        .unwrap();
    crud::resolve(&db, &FixedClock(510), "i", Resolution::Closed, A)
        .await
        .unwrap();
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM tenet_evidence_events").await,
        1,
        "resolving twice concludes the same thing once"
    );

    crud::unresolve(&db, &FixedClock(520), "i").await.unwrap();
    crud::resolve(&db, &FixedClock(530), "i", Resolution::Closed, A)
        .await
        .unwrap();
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM tenet_evidence_events").await,
        2,
        "a reopened and re-closed issue is a new conclusion"
    );

    // Merging snapshots the same evidence with the resolving device as owner.
    crud::resolve(&db, &FixedClock(540), "i2", Resolution::Merged, B)
        .await
        .unwrap();
    let owner = db
        .query_one(
            "SELECT owner_device_id, source_uri, text FROM tenet_evidence_events
             WHERE dedupe_key = 'issue:i2:merged:0'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(owner.0, B);
    assert_eq!(owner.1, "cairn://p/prj/8");

    let first = db
        .query_one(
            "SELECT owner_device_id, text FROM tenet_evidence_events WHERE dedupe_key = 'issue:i:closed:0'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        first.1,
        "Issue cairn://p/prj/7 \u{2014} Move uploads\nResolution: closed\n\nUploads go straight to S3 now."
    );
}

#[tokio::test]
async fn the_issue_event_carries_the_latest_pull_request_and_is_capped() {
    let db = fixture("evidence-hook-pr.db").await;
    let long = "x".repeat(EVENT_TEXT_CHARS * 2);
    db.execute(
        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch,
             target_branch, opened_at, updated_at)
         VALUES ('mr', 'j-design', 'p', 'i', 'Direct uploads', ?1, 'a', 'main', 5, 5)",
        (long,),
    )
    .await
    .unwrap();
    crud::resolve(&db, &FixedClock(500), "i", Resolution::Merged, A)
        .await
        .unwrap();
    let text = db
        .query_one("SELECT text FROM tenet_evidence_events", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert!(
        text.contains("\n\nPull request: Direct uploads\nxxx"),
        "{text}"
    );
    assert_eq!(text.chars().count(), EVENT_TEXT_CHARS);
}

#[tokio::test]
async fn a_long_description_never_crowds_out_the_pull_request() {
    let db = fixture("evidence-hook-long-description.db").await;
    let plan = format!(
        "Plan: publish through the content store. {}",
        "x".repeat(EVENT_TEXT_CHARS * 2)
    );
    db.execute("UPDATE issues SET description = ?1 WHERE id = 'i'", (plan,))
        .await
        .unwrap();
    db.execute(
        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch,
             target_branch, opened_at, updated_at)
         VALUES ('mr', 'j-design', 'p', 'i', 'Direct uploads', 'Adopted direct S3 uploads instead.',
             'a', 'main', 5, 5)",
        (),
    )
    .await
    .unwrap();
    crud::resolve(&db, &FixedClock(500), "i", Resolution::Merged, A)
        .await
        .unwrap();
    let text = db
        .query_one("SELECT text FROM tenet_evidence_events", (), |row| {
            row.text(0)
        })
        .await
        .unwrap();
    assert!(
        text.ends_with("\n\nPull request: Direct uploads\nAdopted direct S3 uploads instead."),
        "what was done survives the cap: {text}"
    );
    assert!(text.contains("Plan: publish through the content store."));
    assert_eq!(text.chars().count(), EVENT_TEXT_CHARS);
}

async fn seed_era(db: &LocalDb, status: &str) {
    db.execute_script(format!(
        "INSERT INTO thread_eras (job_id, seq, start_block, end_block, started_at, ended_at, summary,
             summary_status, summary_model, minted_generation, created_at)
           VALUES ('j-design', 1, 0, 10, 100, 200, 'mechanical', '{status}', NULL, 1, 300);
         INSERT INTO thread_era_children (job_id, era_seq, child_issue_id, child_issue_uri, child_title, final_status)
           VALUES ('j-design', 1, 'i', 'cairn://p/prj/7', 'Move uploads', 'merged');"
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn a_generated_era_summary_snapshots_one_event_and_a_lost_upgrade_none() {
    let db = fixture("evidence-era-hook.db").await;
    seed_era(&db, "fallback").await;
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM tenet_evidence_events").await,
        0,
        "minting a fallback era is not a conclusion"
    );
    let job = crate::threads::era_worker::EraSummaryJob {
        job_id: "j-design".into(),
        seq: 1,
    };
    let upgraded = crate::threads::era_worker::record_generated_summary(
        &db,
        &db,
        &job,
        "Settled on direct uploads.",
        "m",
        A,
        900,
    )
    .await
    .unwrap();
    assert!(upgraded);
    let (uri, kind, key, owner, text) = db
        .query_one(
            "SELECT source_uri, source_kind, dedupe_key, owner_device_id, text FROM tenet_evidence_events",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.text(4)?)),
        )
        .await
        .unwrap();
    assert_eq!(uri, "cairn://p/prj/design/eras/1");
    assert_eq!(kind, "era");
    assert_eq!(key, "era:j-design:1");
    assert_eq!(owner, A);
    assert_eq!(
        text,
        "Thread era cairn://p/prj/design/eras/1\nSummary: Settled on direct uploads.\nChildren:\n- Move uploads (merged) cairn://p/prj/7"
    );

    // The era is generated now, so a second upgrade loses its compare-and-swap.
    let again =
        crate::threads::era_worker::record_generated_summary(&db, &db, &job, "Again.", "m", A, 901)
            .await
            .unwrap();
    assert!(!again);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM tenet_evidence_events").await,
        1
    );
}

#[tokio::test]
async fn an_era_event_lands_in_the_project_routed_database_when_it_differs() {
    let era_db = fixture("evidence-era-routed-a.db").await;
    let project_db = fixture("evidence-era-routed-b.db").await;
    seed_era(&era_db, "fallback").await;
    let job = crate::threads::era_worker::EraSummaryJob {
        job_id: "j-design".into(),
        seq: 1,
    };
    crate::threads::era_worker::record_generated_summary(
        &era_db,
        &project_db,
        &job,
        "Summary.",
        "m",
        A,
        900,
    )
    .await
    .unwrap();
    assert_eq!(
        count(&era_db, "SELECT COUNT(*) FROM tenet_evidence_events").await,
        0
    );
    assert_eq!(
        count(&project_db, "SELECT COUNT(*) FROM tenet_evidence_events").await,
        1
    );
}

// ── Evaluation ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn an_event_with_no_approved_tenets_is_skipped_without_a_network_call() {
    let db = fixture("evidence-no-tenets.db").await;
    let event = add_event(&db, "1", A, "work").await;
    let fake = Fake::new(A, 1_000, &db);
    assert_eq!(
        worker::process(&fake, &db, &event).await,
        Processed::Skipped("no approved tenets")
    );
    assert_eq!(event_row(&db, &event.id).await.0, "skipped");
    assert_eq!(fake.embeds(), 0);
    assert!(fake.judges().is_empty());
}

#[tokio::test]
async fn an_embedding_outage_spends_none_of_an_events_attempts() {
    let db = fixture("evidence-embed-unavailable.db").await;
    approve(&db, 1, "t-design", "Uploads go through the store").await;
    let event = add_event(&db, "1", A, "work").await;
    let before = event_row(&db, &event.id).await;
    // An outage lasting far longer than five attempts' worth of sweeps.
    for _ in 0..8 {
        for failure in [
            EmbedFailure::NoToken,
            EmbedFailure::Paused,
            EmbedFailure::Gateway,
        ] {
            let fake = Fake::new(A, 1_000, &db);
            fake.fail_call(0, failure);
            assert!(matches!(
                worker::process(&fake, &db, &event).await,
                Processed::Deferred(_)
            ));
        }
    }
    assert_eq!(
        event_row(&db, &event.id).await,
        before,
        "the event is exactly as it was: pending, no attempt spent, no error"
    );

    // Once embedding answers, it is judged as if nothing had happened.
    let fake = Fake::new(A, 2_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.set_verdicts(json!([{"tenet": 1, "verdict": "supports", "probability": 0.9}]));
    assert_eq!(
        worker::process(&fake, &db, &event).await,
        Processed::Done(1)
    );
}

#[tokio::test]
async fn a_refused_embedding_backs_off_then_fails_after_five_attempts() {
    let db = fixture("evidence-embed-refused.db").await;
    approve(&db, 1, "t-design", "Uploads go through the store").await;
    let mut event = add_event(&db, "1", A, "work").await;
    let fake = Fake::new(A, 1_000, &db);
    fake.fail_call(0, EmbedFailure::Refused);
    assert!(matches!(
        worker::process(&fake, &db, &event).await,
        Processed::Failed(_)
    ));
    let (state, attempts, next, error) = event_row(&db, &event.id).await;
    assert_eq!((state.as_str(), attempts, next), ("pending", 1, 1_060));
    error.unwrap();

    for attempt in 1..5 {
        event.attempts = attempt;
        let fake = Fake::new(A, 2_000, &db);
        fake.fail_call(0, EmbedFailure::Refused);
        worker::process(&fake, &db, &event).await;
    }
    let (state, attempts, _, _) = event_row(&db, &event.id).await;
    assert_eq!((state.as_str(), attempts), ("failed", 5));
}

#[tokio::test]
async fn tenet_vectors_saved_before_a_failure_persist() {
    let db = fixture("evidence-embed-chunks.db").await;
    for number in 1..=(EMBED_CHUNK as i64 + 1) {
        approve(&db, number, "t-design", &format!("Rule {number}")).await;
    }
    let event = add_event(&db, "1", A, "work").await;
    let fake = Fake::new(A, 1_000, &db);
    fake.fail_call(1, EmbedFailure::Gateway);
    worker::process(&fake, &db, &event).await;
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM resource_embeddings").await,
        EMBED_CHUNK as i64,
        "the first chunk was saved before the second failed"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM resource_embeddings WHERE model = 'fake-embed' AND dims = 4"
        )
        .await,
        EMBED_CHUNK as i64,
        "labelled with the space that produced them"
    );

    // The retry embeds only the tenet still missing, then the event.
    let fake = Fake::new(A, 2_000, &db);
    worker::process(&fake, &db, &event).await;
    let calls = fake.embed_calls.lock().unwrap().clone();
    assert_eq!(calls[0].0.len(), 1);
    assert_eq!(calls[0].1, Purpose::Document);
    assert_eq!(calls[1].1, Purpose::Query);
}

/// A unit vector at cosine `similarity` from the first axis.
fn at_similarity(similarity: f32) -> [f32; 4] {
    [similarity, (1.0 - similarity * similarity).sqrt(), 0.0, 0.0]
}

#[tokio::test]
async fn no_tenet_above_the_similarity_floor_skips_the_judge() {
    let db = fixture("evidence-knn-floor.db").await;
    approve(&db, 1, "t-design", "LEASE rule").await;
    let below = add_event(&db, "1", A, "BELOW work").await;
    let above = add_event(&db, "2", A, "ABOVE work").await;
    let fake = Fake::new(A, 1_000, &db)
        .needle("LEASE", &[1.0, 0.0, 0.0, 0.0])
        .needle("BELOW", &at_similarity(KNN_FLOOR - 0.005))
        .needle("ABOVE", &at_similarity(KNN_FLOOR + 0.005));
    assert_eq!(
        worker::process(&fake, &db, &below).await,
        Processed::Skipped("no tenet is near enough")
    );
    assert_eq!(event_row(&db, &below.id).await.0, "skipped");

    assert_eq!(
        worker::process(&fake, &db, &above).await,
        Processed::Done(0)
    );
}

#[tokio::test]
async fn only_the_five_nearest_tenets_are_judged() {
    let db = fixture("evidence-top-k.db").await;
    let mut fake = Fake::new(A, 1_000, &db).needle("WORK", &[1.0, 0.0, 0.0, 0.0]);
    for number in 1..=7 {
        approve(&db, number, "t-design", &format!("NEAR{number} rule")).await;
        let x = 1.0 - number as f32 * 0.05;
        fake = fake.needle(
            &format!("NEAR{number} "),
            &[x, (1.0 - x * x).sqrt(), 0.0, 0.0],
        );
    }
    let event = add_event(&db, "1", A, "WORK").await;
    worker::process(&fake, &db, &event).await;
    let judged = fake.judges();
    assert_eq!(judged.len(), 1, "one decision per event");
    let names: Vec<_> = judged[0]
        .questions
        .iter()
        .map(|question| question.name.as_str())
        .collect();
    assert_eq!(
        names,
        ["tenet-1", "tenet-2", "tenet-3", "tenet-4", "tenet-5"]
    );
    assert!(judged[0].questions[0]
        .instructions
        .contains("Statement: NEAR1 rule"));
}

#[tokio::test]
async fn each_candidate_is_one_choice_question_about_the_event_text() {
    let db = fixture("evidence-question-shape.db").await;
    approve(
        &db,
        12,
        "t-design",
        "Artifacts go through the store, not direct S3 upload",
    )
    .await;
    let event = add_event(&db, "1", A, "Uploads go straight to S3 now.").await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    worker::process(&fake, &db, &event).await;
    let [call] = fake.judges().try_into().unwrap();
    assert_eq!(call.project_id, "p", "the event's own project scope");
    assert_eq!(
        call.input, "Uploads go straight to S3 now.",
        "the event is the decision's input, sent once"
    );
    let [question] = call.questions.try_into().unwrap();
    let QuestionKind::Choice { options, .. } = &question.kind else {
        panic!("a choice question: {question:?}");
    };
    let values: Vec<_> = options.iter().map(|option| option.value.as_str()).collect();
    assert_eq!(values, ["supports", "contradicts", "neither"]);
    let instructions = &question.instructions;
    assert!(
        instructions.contains("Statement: Artifacts go through the store, not direct S3 upload"),
        "{instructions}"
    );
}

/// Every stored evidence row as `(tenet, sign, confidence, measured_by,
/// model, owner, evaluated_at, source)`.
#[allow(clippy::type_complexity)]
async fn stored_evidence(
    db: &LocalDb,
) -> Vec<(
    String,
    String,
    f64,
    Option<String>,
    String,
    String,
    i64,
    String,
)> {
    db.query_all(
        "SELECT tenet_id, sign, confidence, measured_by, model, owner_device_id, evaluated_at,
                source_uri
         FROM tenet_evidence ORDER BY tenet_id",
        (),
        |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.f64(2)?,
                row.opt_text(3)?,
                row.text(4)?,
                row.text(5)?,
                row.i64(6)?,
                row.text(7)?,
            ))
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn only_measured_supports_and_contradicts_at_the_floor_are_stored() {
    let db = fixture("evidence-confidence.db").await;
    for (number, word) in [
        (1, "ALPHA"),
        (2, "BETA"),
        (3, "GAMMA"),
        (4, "DELTA"),
        (5, "EPSILON"),
    ] {
        approve(&db, number, "t-design", &format!("{word} rule")).await;
    }
    let event = add_event(&db, "5012", A, "ALPHA BETA GAMMA DELTA EPSILON work").await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.set_verdicts(json!([
        {"tenet": 1, "verdict": "contradicts", "probability": 0.69},
        {"tenet": 2, "verdict": "supports", "probability": 0.7},
        {"tenet": 3, "verdict": "neither", "probability": 0.95},
        // The model declined this one tenet: no row, and the event still
        // counts as evaluated.
        {"tenet": 4, "refused": true},
        // A pick with no reported probabilities cannot be shown to clear the
        // floor.
        {"tenet": 5, "verdict": "contradicts", "probability": 0.99, "noProbabilities": true}
    ]));
    assert_eq!(
        worker::process(&fake, &db, &event).await,
        Processed::Done(1)
    );
    let stored = stored_evidence(&db).await;
    assert_eq!(stored.len(), 1, "{stored:?}");
    let row = &stored[0];
    assert_eq!((row.0.as_str(), row.1.as_str()), ("tenet-2", "supports"));
    assert!(
        (row.2 - 0.7).abs() < 1e-9,
        "the chosen option's probability, not the rescaled confidence: {}",
        row.2
    );
    assert_eq!(row.3.as_deref(), Some("logprobs"));
    assert_eq!(
        (row.4.as_str(), row.5.as_str(), row.6),
        ("fake-decider", A, 1_000)
    );
    assert_eq!(row.7, "cairn://p/prj/5012");
    assert_eq!(event_row(&db, &event.id).await.0, "done");
    assert_eq!(fake.emitter.events_named("db-change").len(), 1);
}

#[tokio::test]
async fn a_measured_answer_at_the_floor_stores_its_probability_and_method() {
    let db = fixture("evidence-at-floor.db").await;
    approve(&db, 1, "t-design", "Rule").await;
    let event = add_event(&db, "1", A, "work").await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.set_verdicts(json!([{
        "tenet": 1,
        "verdict": "contradicts",
        "probability": CONFIDENCE_FLOOR,
        "measuredBy": "native"
    }]));
    assert_eq!(
        worker::process(&fake, &db, &event).await,
        Processed::Done(1)
    );
    let [row] = stored_evidence(&db).await.try_into().unwrap();
    assert_eq!(row.1, "contradicts");
    assert!((row.2 - CONFIDENCE_FLOOR).abs() < 1e-9);
    assert_eq!(row.3.as_deref(), Some("native"));
    assert_eq!(row.4, "fake-decider", "the model decide reports");
    let view = crate::tenets::get(&db, "p", 1).await.unwrap().unwrap();
    assert_eq!(view.evidence[0].measured_by.as_deref(), Some("native"));
}

const REFUSAL: &str =
    "No decision-capable model is configured. Add a custom provider in Settings → Providers.";

#[tokio::test]
async fn with_no_decision_capable_offer_the_event_is_skipped_with_the_refusal_until_restart() {
    let db = fixture("evidence-unanswerable.db").await;
    approve(&db, 1, "t-design", "LEASE rule").await;
    let refused = add_event(&db, "1", A, "ABOVE work").await;
    let fake = Fake::new(A, 1_000, &db)
        .needle("LEASE", &[1.0, 0.0, 0.0, 0.0])
        .needle("ABOVE", &[1.0, 0.0, 0.0, 0.0]);
    fake.fail_judge(DecisionFailure::Unanswerable(REFUSAL.into()));
    assert_eq!(
        worker::process(&fake, &db, &refused).await,
        Processed::Unanswerable(REFUSAL.into())
    );
    let (state, attempts, _, error) = event_row(&db, &refused.id).await;
    assert_eq!(
        (state.as_str(), attempts, error.as_deref()),
        ("skipped", 0, Some(REFUSAL)),
        "settled with the refusal as its reason, not as a failed attempt"
    );

    // The periodic sweep never re-asks: nothing is due.
    fake.now.store(1_000_000, Ordering::SeqCst);
    assert!(worker::drain_due(&fake).await.is_empty());

    // An event skipped for an ordinary reason, after an earlier failed
    // attempt left a `last_error`, is not mistaken for a refusal.
    let mut ordinary = add_event(&db, "2", A, "unrelated work").await;
    fake.fail_call(fake.embeds(), EmbedFailure::Refused);
    worker::process(&fake, &db, &ordinary).await;
    assert!(event_row(&db, &ordinary.id).await.3.is_some());
    ordinary.attempts = 1;
    assert_eq!(
        worker::process(&fake, &db, &ordinary).await,
        Processed::Skipped("no tenet is near enough")
    );
    assert_eq!(
        event_row(&db, &ordinary.id).await.3,
        None,
        "an ordinary skip clears the failure it followed"
    );

    // Startup re-queues only the refusal; once an offer answers, it is judged.
    assert_eq!(worker::requeue_unanswerable(&fake).await, 1);
    assert_eq!(
        event_row(&db, &refused.id).await,
        ("pending".into(), 0, 0, None)
    );
    assert_eq!(event_row(&db, &ordinary.id).await.0, "skipped");
    assert_eq!(
        worker::requeue_unanswerable(&fake.as_device(B)).await,
        0,
        "only the owning machine re-queues its events"
    );
    *fake.judge_failure.lock().unwrap() = None;
    fake.set_verdicts(json!([{"tenet": 1, "verdict": "supports", "probability": 0.9}]));
    assert_eq!(worker::drain_due(&fake).await, [Processed::Done(1)]);
}

#[tokio::test]
async fn a_refusal_is_re_asked_when_the_decision_inputs_change_and_never_while_they_hold() {
    let db = fixture("evidence-requeue-on-change.db").await;
    approve(&db, 1, "t-design", "Rule").await;
    let refused = add_event(&db, "1", A, "work").await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.fail_judge(DecisionFailure::Unanswerable(REFUSAL.into()));
    fake.set_inputs("decisionModel=Some(\"typesafe/jev-1.14\"); decide=");
    let mut inputs = RefusalInputs::default();

    // The pending event is judged under what this sweep records.
    assert_eq!(inputs.requeue_changed(&fake).await, 0);
    assert_eq!(
        worker::drain_due(&fake).await,
        [Processed::Unanswerable(REFUSAL.into())]
    );

    // While nothing changes, the refusal is never asked again.
    for minute in 1..=3 {
        fake.now.store(1_000 + minute * 60, Ordering::SeqCst);
        assert_eq!(inputs.requeue_changed(&fake).await, 0);
        assert!(worker::drain_due(&fake).await.is_empty());
    }
    assert_eq!(event_row(&db, &refused.id).await.0, "skipped");

    // Another machine's view of the change re-queues none of this one's.
    let other = fake.as_device(B);
    let mut other_inputs = RefusalInputs::default();
    other.set_inputs("anything");
    assert_eq!(other_inputs.requeue_changed(&other).await, 0);
    other.set_inputs("anything else");
    assert_eq!(other_inputs.requeue_changed(&other).await, 0);

    // The setting changes, still refused: re-asked once, then parked again.
    fake.set_inputs("decisionModel=Some(\"openrouter/typesafe/jev-1.14\"); decide=");
    assert_eq!(inputs.requeue_changed(&fake).await, 1);
    assert_eq!(event_row(&db, &refused.id).await.0, "pending");
    assert_eq!(
        worker::drain_due(&fake).await,
        [Processed::Unanswerable(REFUSAL.into())]
    );
    assert_eq!(inputs.requeue_changed(&fake).await, 0);

    // The catalog gains a decide offer: re-asked and judged.
    fake.set_inputs(
        "decisionModel=Some(\"openrouter/typesafe/jev-1.14\"); decide=openrouter/typesafe/jev-1.14@system-one",
    );
    *fake.judge_failure.lock().unwrap() = None;
    fake.set_verdicts(json!([{"tenet": 1, "verdict": "supports", "probability": 0.9}]));
    assert_eq!(inputs.requeue_changed(&fake).await, 1);
    assert_eq!(worker::drain_due(&fake).await, [Processed::Done(1)]);

    // With nothing owed, a later change has nothing to re-queue.
    fake.set_inputs("decisionModel=None; decide=");
    assert_eq!(inputs.requeue_changed(&fake).await, 0);
    assert_eq!(event_row(&db, &refused.id).await.0, "done");
}

#[tokio::test]
async fn a_backfilled_refusal_keeps_its_first_attempt_time() {
    let db = fixture("evidence-backfill-time.db").await;
    approve(&db, 1, "t-design", "Rule").await;
    let event = add_event(&db, "1", A, "work").await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.fail_judge(DecisionFailure::Unanswerable(REFUSAL.into()));
    assert_eq!(
        worker::drain_due(&fake).await,
        [Processed::Unanswerable(REFUSAL.into())]
    );

    // Re-queued and refused again two days on: still dated by the first try.
    fake.now.store(1_000 + 2 * DAY, Ordering::SeqCst);
    assert_eq!(worker::requeue_unanswerable(&fake).await, 1);
    assert_eq!(
        worker::drain_due(&fake).await,
        [Processed::Unanswerable(REFUSAL.into())]
    );

    // Judged six days on, once something answers.
    fake.now.store(1_000 + 6 * DAY, Ordering::SeqCst);
    assert_eq!(worker::requeue_unanswerable(&fake).await, 1);
    *fake.judge_failure.lock().unwrap() = None;
    fake.set_verdicts(json!([{"tenet": 1, "verdict": "contradicts", "probability": 0.9}]));
    assert_eq!(worker::drain_due(&fake).await, [Processed::Done(1)]);
    assert_eq!(evaluated_at(&db, &event.id).await, Some(1_000));
    let [row] = stored_evidence(&db).await.try_into().unwrap();
    assert_eq!(
        row.6, 1_000,
        "the backfilled evidence is dated by the first attempt, so a window read after the judge came back does not see it as new"
    );

    // Work concluded after the outage is dated when it is judged.
    let fresh = add_event(&db, "2", A, "more work").await;
    assert_eq!(worker::drain_due(&fake).await, [Processed::Done(1)]);
    assert_eq!(evaluated_at(&db, &fresh.id).await, Some(1_000 + 6 * DAY));
}

fn refusals(refused: i64, judgeable: i64) -> events::RefusalCounts {
    events::RefusalCounts {
        refused,
        judgeable,
        latest: Some(REFUSAL.into()),
    }
}

#[test]
fn the_refusal_watch_raises_past_a_small_share_repeats_hourly_and_clears() {
    let mut watch = RefusalWatch::default();
    assert_eq!(
        watch.observe(refusals(2, 2), 0),
        None,
        "a stray refusal or two is not a dark judge"
    );
    assert_eq!(
        watch.observe(refusals(5, 100), 0),
        None,
        "5% refused is under the rate"
    );

    assert_eq!(
        watch.observe(refusals(3, 3), 10),
        Some(RefusalSignal::Raised(refusals(3, 3)))
    );
    assert_eq!(
        watch.observe(refusals(9, 9), 10 + worker::REFUSAL_REPEAT_SECS - 1),
        None,
        "a raised watch does not repeat itself every sweep"
    );
    assert_eq!(
        watch.observe(refusals(30, 30), 10 + worker::REFUSAL_REPEAT_SECS),
        Some(RefusalSignal::Raised(refusals(30, 30)))
    );

    assert_eq!(
        watch.observe(refusals(3, 100), 20_000),
        Some(RefusalSignal::Cleared)
    );
    assert_eq!(watch.observe(refusals(3, 100), 20_060), None);
    assert_eq!(
        watch.observe(refusals(11, 100), 20_120),
        Some(RefusalSignal::Raised(refusals(11, 100))),
        "raised again at once after clearing"
    );
}

#[tokio::test]
async fn a_judge_refusing_every_event_raises_the_refusal_watch() {
    let db = fixture("evidence-refusal-watch.db").await;
    approve(&db, 1, "t-design", "Rule").await;
    let fake = Fake::new(A, 100_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.fail_judge(DecisionFailure::Unanswerable(REFUSAL.into()));
    let mut watch = RefusalWatch::default();
    for key in ["1", "2", "3"] {
        add_event(&db, key, A, "work").await;
    }
    assert_eq!(watch.check(&fake).await, None, "nothing settled yet");

    assert_eq!(worker::drain_due(&fake).await.len(), 3);
    assert_eq!(
        watch.check(&fake).await,
        Some(RefusalSignal::Raised(refusals(3, 3)))
    );
    assert_eq!(
        RefusalWatch::default().check(&fake.as_device(B)).await,
        None,
        "another machine's refusals are not this one's"
    );

    fake.now
        .store(100_000 + worker::REFUSAL_WINDOW_SECS + 1, Ordering::SeqCst);
    assert_eq!(
        watch.check(&fake).await,
        Some(RefusalSignal::Cleared),
        "refusals older than the window no longer count"
    );
}

#[tokio::test]
async fn a_failed_decision_backs_off_like_any_failed_attempt() {
    let db = fixture("evidence-decision-failed.db").await;
    approve(&db, 1, "t-design", "Rule").await;
    let event = add_event(&db, "1", A, "work").await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.fail_judge(DecisionFailure::Failed("the provider returned 503".into()));
    assert!(matches!(
        worker::process(&fake, &db, &event).await,
        Processed::Failed(error) if error.contains("503")
    ));
    let (state, attempts, next, error) = event_row(&db, &event.id).await;
    assert_eq!((state.as_str(), attempts, next), ("pending", 1, 1_060));
    error.unwrap();
    assert_eq!(
        worker::requeue_unanswerable(&fake).await,
        0,
        "a pending retry is not a refusal"
    );
}

#[tokio::test]
async fn only_the_owning_machine_evaluates_an_event() {
    let db = fixture("evidence-two-runners-events.db").await;
    approve(&db, 1, "t-design", "Rule").await;
    let event = add_event(&db, "1", A, "work").await;
    let base = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);

    let runner_b = base.as_device(B);
    assert!(worker::drain_due(&runner_b).await.is_empty());
    assert_eq!(
        event_row(&db, &event.id).await,
        ("pending".into(), 0, 0, None)
    );

    let runner_a = base.as_device(A);
    assert_eq!(worker::drain_due(&runner_a).await.len(), 1);
    assert_eq!(event_row(&db, &event.id).await.0, "done");
}

#[tokio::test]
async fn the_read_projection_carries_evidence_newest_first() {
    let db = fixture("evidence-projection.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 0.8, 100, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 0.9, 300, A).await;
    let view = crate::tenets::get(&db, "p", 1).await.unwrap().unwrap();
    let sources: Vec<_> = view
        .evidence
        .iter()
        .map(|e| e.source_uri.as_str())
        .collect();
    assert_eq!(sources, ["cairn://p/prj/2", "cairn://p/prj/1"]);
    assert_eq!(view.evidence[0].sign, "contradicts");
    assert!((view.evidence[0].confidence - 0.9).abs() < 1e-9);
}

// ── The contradiction wake ──────────────────────────────────────────────────

async fn contradiction(
    db: &LocalDb,
    tenet: &str,
    source: &str,
    confidence: f64,
    at: i64,
    owner: &str,
) {
    let event = add_event(db, &format!("e-{source}"), owner, "work").await;
    db.execute(
        "INSERT INTO tenet_evidence (id, project_id, tenet_id, event_id, source_uri, sign,
             confidence, model, owner_device_id, evaluated_at)
         VALUES (?1, 'p', ?2, ?3, ?4, 'contradicts', ?5, 'm', ?6, ?7)",
        cairn_db::turso::params![
            stable_id("tenet-evidence", &format!("{tenet}:{source}")),
            tenet,
            event.id.as_str(),
            source,
            confidence,
            owner,
            at
        ],
    )
    .await
    .unwrap();
}

async fn messages(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-design') ORDER BY created_at, id",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn alerted_at(db: &LocalDb, tenet: &str) -> Option<i64> {
    db.query_one(
        "SELECT contradiction_alerted_at FROM tenets WHERE id = ?1",
        (tenet.to_string(),),
        |row| row.opt_i64(0),
    )
    .await
    .unwrap()
}

/// The wake that consumed the contradiction from `source`, if any has.
async fn consumed_by(db: &LocalDb, source: &str) -> Option<String> {
    db.query_one(
        "SELECT consumed_by_wake FROM tenet_evidence WHERE source_uri = ?1",
        (source.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .unwrap()
}

/// Bring the contradiction from `source`, and the event it cites, from one
/// replica's database into another, as Turso Sync applies a pulled row: an
/// upsert on its primary key, carrying the row exactly as its writer left it.
async fn replicate(from: &LocalDb, to: &LocalDb, source: &str) {
    let event = from
        .query_one(
            "SELECT ev.id, ev.project_id, ev.source_uri, ev.source_kind, ev.dedupe_key,
                    ev.owner_device_id, ev.text, ev.state, ev.created_at
             FROM tenet_evidence_events ev JOIN tenet_evidence e ON e.event_id = ev.id
             WHERE e.source_uri = ?1",
            (source.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.text(6)?,
                    row.text(7)?,
                    row.i64(8)?,
                ))
            },
        )
        .await
        .unwrap();
    to.execute(
        "INSERT INTO tenet_evidence_events (id, project_id, source_uri, source_kind, dedupe_key,
             owner_device_id, text, state, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(id) DO UPDATE SET state = excluded.state",
        cairn_db::turso::params![
            event.0, event.1, event.2, event.3, event.4, event.5, event.6, event.7, event.8
        ],
    )
    .await
    .unwrap();
    let evidence = from
        .query_one(
            "SELECT id, project_id, tenet_id, event_id, source_uri, sign, confidence, model,
                    owner_device_id, evaluated_at
             FROM tenet_evidence WHERE source_uri = ?1",
            (source.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.f64(6)?,
                    row.text(7)?,
                    row.text(8)?,
                    row.i64(9)?,
                ))
            },
        )
        .await
        .unwrap();
    to.execute(
        "INSERT INTO tenet_evidence (id, project_id, tenet_id, event_id, source_uri, sign,
             confidence, model, owner_device_id, evaluated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT(id) DO UPDATE SET confidence = excluded.confidence",
        cairn_db::turso::params![
            evidence.0, evidence.1, evidence.2, evidence.3, evidence.4, evidence.5, evidence.6,
            evidence.7, evidence.8, evidence.9
        ],
    )
    .await
    .unwrap();
}

const T0: i64 = 1_760_000_000;

#[tokio::test]
async fn the_wake_fires_once_from_the_owner_of_the_newest_contradiction_after_it_settles() {
    let db = fixture("evidence-two-runners-wake.db").await;
    let tenet = approve(&db, 12, "t-design", "Artifacts go through the store").await;
    contradiction(&db, &tenet, "cairn://p/prj/5012", 0.86, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/5013", 0.78, T0 + 10, B).await;

    let a = Fake::new(A, T0 + 10 + WAKE_SETTLE_SECS - 1, &db);
    let b = a.as_device(B);
    assert_eq!(wake::recheck_contradictions(&a).await, 0);
    assert_eq!(wake::recheck_contradictions(&b).await, 0, "not settled yet");
    assert!(messages(&db).await.is_empty());

    let settled = T0 + 10 + WAKE_SETTLE_SECS;
    a.now.store(settled, Ordering::SeqCst);
    b.now.store(settled, Ordering::SeqCst);
    assert_eq!(
        wake::recheck_contradictions(&a).await,
        0,
        "A does not own the newest row"
    );
    assert_eq!(wake::recheck_contradictions(&b).await, 1);
    assert_eq!(wake::recheck_contradictions(&b).await, 0);
    assert_eq!(wake::recheck_contradictions(&a).await, 0);

    let sent = messages(&db).await;
    assert_eq!(sent.len(), 1);
    assert_eq!(
        alerted_at(&db, &tenet).await,
        Some(settled),
        "the last alert is when the wake fired"
    );
    let wake = consumed_by(&db, "cairn://p/prj/5012")
        .await
        .expect("consumed");
    assert_eq!(
        consumed_by(&db, "cairn://p/prj/5013").await.as_deref(),
        Some(wake.as_str()),
        "the wake consumes every row it counted"
    );
    assert_eq!(
        count(
            &db,
            &format!("SELECT COUNT(*) FROM messages WHERE id = '{wake}'")
        )
        .await,
        1,
        "rows are stamped with the wake's message id"
    );
    assert_eq!(*b.nudges.lock().unwrap(), ["j-design".to_string()]);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient = 'j-design' AND key = 'tenet-contradiction:tenet-12'"
        )
        .await,
        1
    );
}

/// The contradictions the next wake would count for `tenet`.
async fn counted(db: &LocalDb, tenet: &str) -> Vec<wake::OwedRow> {
    let tenet = tenet.to_string();
    db.read(move |conn| {
        let tenet = tenet.clone();
        Box::pin(async move { wake::unconsumed_conn(conn, &tenet).await })
    })
    .await
    .unwrap()
}

async fn dismiss_as_proposer(db: &LocalDb, number: i64, source: &str) -> Dismissed {
    dismiss(
        db,
        &CapturingEmitter::new(),
        T0,
        "p",
        number,
        "t-design",
        Dismissal {
            source_uri: source.into(),
            reason: "the judge misread routine work".into(),
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_dismissed_contradiction_carries_no_weight_and_is_never_consumed() {
    let db = fixture("evidence-dismissed.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 0.9, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 0.9, T0, A).await;
    let now = T0 + DAY;
    let fake = Fake::new(A, now, &db);
    assert!(wake::weight(&counted(&db, &tenet).await, now) >= WAKE_THRESHOLD);

    let dismissed = dismiss_as_proposer(&db, 1, "cairn://p/prj/2").await;
    assert!(!dismissed.already_counted);
    assert_eq!(
        wake::recheck_contradictions(&fake).await,
        0,
        "what is left weighs less than the threshold"
    );

    contradiction(&db, &tenet, "cairn://p/prj/3", 0.9, T0, A).await;
    assert_eq!(wake::recheck_contradictions(&fake).await, 1);
    assert!(consumed_by(&db, "cairn://p/prj/1").await.is_some());
    assert_eq!(
        consumed_by(&db, "cairn://p/prj/2").await,
        None,
        "a dismissed row is not consumed"
    );

    // Dismissing a row a wake already counted does not retract that wake.
    let late = dismiss_as_proposer(&db, 1, "cairn://p/prj/3").await;
    assert!(late.already_counted);
    assert!(consumed_by(&db, "cairn://p/prj/3").await.is_some());
    assert_eq!(messages(&db).await.len(), 1);
}

#[tokio::test]
async fn old_contradictions_decay_below_the_threshold() {
    let db = fixture("evidence-decay.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 1.0, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 1.0, T0, A).await;
    let fake = Fake::new(A, T0 + 90 * DAY, &db);
    assert_eq!(wake::recheck_contradictions(&fake).await, 0);
    assert!((decayed(1.0, T0, T0 + 30 * DAY) - 0.5).abs() < 1e-9);
}

#[tokio::test]
async fn a_superseded_tenet_never_wakes() {
    let db = fixture("evidence-superseded.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 0.9, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 0.9, T0, A).await;
    db.execute("UPDATE tenets SET status = 'superseded'", ())
        .await
        .unwrap();
    let fake = Fake::new(A, T0 + DAY, &db);
    assert_eq!(wake::recheck_contradictions(&fake).await, 0);
}

#[tokio::test]
async fn an_unreachable_thread_keeps_the_wake_owed_until_it_can_be_reached() {
    let db = fixture("evidence-unreachable.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 0.9, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 0.9, T0, A).await;
    let fake = Fake::new(A, T0 + DAY, &db);

    db.execute(
        "UPDATE threads SET status = 'closed' WHERE id = 't-design'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(wake::recheck_contradictions(&fake).await, 0);
    assert_eq!(
        consumed_by(&db, "cairn://p/prj/1").await,
        None,
        "a closed thread leaves every row unconsumed"
    );

    db.execute(
        "UPDATE threads SET status = 'active' WHERE id = 't-design'",
        (),
    )
    .await
    .unwrap();
    db.execute("DELETE FROM runs WHERE id = 'run-design'", ())
        .await
        .unwrap();
    assert_eq!(wake::recheck_contradictions(&fake).await, 0);
    assert_eq!(
        consumed_by(&db, "cairn://p/prj/2").await,
        None,
        "no run leaves every row unconsumed"
    );

    db.execute(
        "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
         VALUES ('run-design', 'p', 'j-design', 'live', 2, 2)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(wake::recheck_contradictions(&fake).await, 1);
    assert!(consumed_by(&db, "cairn://p/prj/1").await.is_some());
}

#[tokio::test]
async fn a_contradiction_that_lands_after_a_wake_counts_toward_the_next() {
    let db = fixture("evidence-late-contradiction.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 0.9, T0, B).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 0.9, T0, B).await;
    let event = add_event(&db, "late", A, "late work").await;

    // A starts judging at T0+200. While its judge is out, B's sweep fires the
    // wake over the rows it has, and A's clock moves to T0+300.
    let runner_b = Arc::new(Fake::new(B, T0 + 250, &db));
    let runner_a = Fake::new(A, T0 + 200, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    runner_a.set_verdicts(json!([{"tenet": 1, "verdict": "contradicts", "probability": 0.9}]));
    runner_a.judge_advance.store(100, Ordering::SeqCst);
    *runner_a.during_judge.lock().unwrap() = Some(runner_b.clone());
    assert_eq!(
        worker::process(&runner_a, &db, &event).await,
        Processed::Done(1)
    );
    assert_eq!(
        messages(&db).await.len(),
        1,
        "B fired while A's judge was out"
    );

    let late_at = db
        .query_one(
            "SELECT evaluated_at FROM tenet_evidence WHERE source_uri = 'cairn://p/prj/late'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        late_at,
        T0 + 300,
        "dated when it landed, not when judging began"
    );
    assert_eq!(
        consumed_by(&db, "cairn://p/prj/late").await,
        None,
        "B's wake did not count it"
    );

    contradiction(&db, &tenet, "cairn://p/prj/3", 0.9, T0 + 400, A).await;
    runner_a
        .now
        .store(T0 + 400 + WAKE_SETTLE_SECS, Ordering::SeqCst);
    assert_eq!(wake::recheck_contradictions(&runner_a).await, 1);
    // Both messages land in the same wall-clock second, so read them by
    // content rather than order.
    let sent = messages(&db).await;
    assert_eq!(sent.len(), 2);
    let counting_late: Vec<_> = sent
        .iter()
        .filter(|message| message.contains("- contradicts cairn://p/prj/late ("))
        .collect();
    assert_eq!(
        counting_late.len(),
        1,
        "the late contradiction is counted by the next wake: {sent:?}"
    );
    assert!(counting_late[0].contains("- contradicts cairn://p/prj/3 ("));
}

#[tokio::test]
async fn a_contradiction_replicated_in_after_a_wake_counts_toward_the_next_however_old() {
    // Two replicas of one team project, each with its own database view.
    let replica_a = fixture("evidence-delayed-replica-a.db").await;
    let replica_b = fixture("evidence-delayed-replica-b.db").await;
    let tenet = approve(&replica_a, 1, "t-design", "Rule").await;
    approve(&replica_b, 1, "t-design", "Rule").await;

    // A records contradictions at T0+100 and T0+110. B, offline, records one
    // at T0+105 that has not reached A.
    contradiction(&replica_a, &tenet, "cairn://p/prj/100", 0.9, T0 + 100, A).await;
    contradiction(&replica_a, &tenet, "cairn://p/prj/110", 0.9, T0 + 110, A).await;
    contradiction(&replica_b, &tenet, "cairn://p/prj/105", 0.9, T0 + 105, B).await;

    let fired_at = T0 + 110 + WAKE_SETTLE_SECS;
    let runner_a = Fake::new(A, fired_at, &replica_a);
    let runner_b = Fake::new(B, fired_at, &replica_b);
    assert_eq!(wake::recheck_contradictions(&runner_a).await, 1);
    assert_eq!(
        wake::recheck_contradictions(&runner_b).await,
        0,
        "B's one row weighs less than the threshold"
    );
    let first = messages(&replica_a).await;
    assert_eq!(first.len(), 1);

    // B's push lands after A's wake, carrying a row older than every row that
    // wake counted and older than the alert itself.
    replicate(&replica_b, &replica_a, "cairn://p/prj/105").await;
    assert!(alerted_at(&replica_a, &tenet).await.unwrap() > T0 + 105);
    assert_eq!(
        consumed_by(&replica_a, "cairn://p/prj/105").await,
        None,
        "no wake counted it, so it is still owed"
    );
    runner_a.now.store(fired_at + DAY, Ordering::SeqCst);
    assert_eq!(
        wake::recheck_contradictions(&runner_a).await,
        0,
        "alone it weighs less than the threshold, and B owns it"
    );

    // One more contradiction crosses the threshold, and the next wake lists
    // exactly the rows no wake has counted.
    contradiction(&replica_a, &tenet, "cairn://p/prj/300", 0.9, T0 + 300, A).await;
    runner_a
        .now
        .store(T0 + 300 + WAKE_SETTLE_SECS, Ordering::SeqCst);
    assert_eq!(wake::recheck_contradictions(&runner_a).await, 1);
    let sent = messages(&replica_a).await;
    assert_eq!(sent.len(), 2);

    let first_wake = consumed_by(&replica_a, "cairn://p/prj/100").await.unwrap();
    let next_wake = consumed_by(&replica_a, "cairn://p/prj/105").await.unwrap();
    assert_ne!(first_wake, next_wake);
    assert_eq!(
        consumed_by(&replica_a, "cairn://p/prj/110")
            .await
            .as_deref(),
        Some(first_wake.as_str())
    );
    assert_eq!(
        consumed_by(&replica_a, "cairn://p/prj/300")
            .await
            .as_deref(),
        Some(next_wake.as_str())
    );
    assert_eq!(wake::recheck_contradictions(&runner_a).await, 0);
}

#[tokio::test]
async fn a_wake_whose_consumption_was_lost_is_restamped_not_resent() {
    let db = fixture("evidence-lost-consumption.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 0.9, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 0.9, T0, A).await;
    let fake = Fake::new(A, T0 + DAY, &db);
    assert_eq!(wake::recheck_contradictions(&fake).await, 1);
    let wake = consumed_by(&db, "cairn://p/prj/1").await.unwrap();

    // A stale replay of the rows as first written clears their stamps.
    db.execute(
        "UPDATE tenet_evidence SET consumed_by_wake = NULL, consumed_at = NULL",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        wake::recheck_contradictions(&fake).await,
        0,
        "the same rows are the same wake, already sent"
    );
    assert_eq!(messages(&db).await.len(), 1);
    assert_eq!(fake.nudges.lock().unwrap().len(), 1);
    for source in ["cairn://p/prj/1", "cairn://p/prj/2"] {
        assert_eq!(
            consumed_by(&db, source).await.as_deref(),
            Some(wake.as_str())
        );
    }
}

// ── The judgement ───────────────────────────────────────────────────────────

#[tokio::test]
async fn the_decision_asks_valid_questions_and_parses_by_name() {
    let db = fixture("evidence-parse.db").await;
    approve(&db, 3, "t-design", "Three").await;
    approve(&db, 9, "t-design", "Nine").await;
    let views = crate::tenets::list(
        &db,
        "p",
        &crate::tenets::TenetFilter {
            statuses: vec![crate::tenets::TenetStatus::Approved],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let candidates: Vec<_> = views.iter().collect();
    let decision = judge::decision(&candidates, false, &[]);
    assert!(decision.problems().is_empty(), "{:?}", decision.problems());
    let with_retires = judge::decision(&candidates, true, &[]);
    assert!(
        with_retires.problems().is_empty(),
        "{:?}",
        with_retires.problems()
    );
    assert_eq!(decision.models, None, "the first decision-capable offer");
    assert!(
        cairn_models::decide::unmeasurable(
            &decision.questions,
            cairn_models::types::catalog::Wire::OpenAiChatCompletions
        )
        .is_empty(),
        "a chat logprobs offer can ask it"
    );

    // Answers are matched by name, whatever order they come back in. A pick
    // that is not a sign, and an answer to a tenet never asked, are ignored.
    let choice = |name: &str, pick: &str| DecisionAnswer::Choice {
        name: name.into(),
        measured_by: MeasuredBy::Native,
        pick: pick.into(),
        confidence: Some(0.4),
        probabilities: vec![
            OptionProbability {
                value: pick.into(),
                probability: 0.6,
            },
            OptionProbability {
                value: "neither".into(),
                probability: 0.4,
            },
        ],
    };
    let answered = Decision {
        provider: "custom:x".into(),
        model: "m".into(),
        answers: vec![
            choice("tenet-9", "contradicts"),
            choice("tenet-3", "maybe"),
            choice("tenet-4", "supports"),
        ],
        prompt_tokens: None,
        usage: Default::default(),
    };
    let verdicts = judge::parse(&answered, &candidates);
    assert_eq!(verdicts.len(), 1, "{verdicts:?}");
    assert_eq!(views[verdicts[0].candidate].row.number, 9);
    assert_eq!(verdicts[0].sign, judge::Sign::Contradicts);
    assert_eq!(
        verdicts[0].probability,
        Some(0.6),
        "the pick's probability, not its confidence"
    );
    assert_eq!(verdicts[0].measured_by, MeasuredBy::Native);
}

/// The judge goes through `decide` and nowhere else: no Response is built,
/// named, or invoked anywhere in the tenets module.
#[test]
fn nothing_in_tenets_reaches_the_responses_layer() {
    fn sources(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                sources(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push(path);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/tenets");
    let mut files = Vec::new();
    sources(&root, &mut files);
    assert!(files.len() > 5, "found the module's sources: {files:?}");
    // Split so this file does not match its own needles.
    let needles = [
        concat!("crate::", "responses"),
        concat!("Response", "Definition"),
        concat!("Response", "Outcome"),
        concat!("invoke_", "definition"),
    ];
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        for needle in needles {
            assert!(
                !text.contains(needle),
                "{} mentions {needle}",
                file.display()
            );
        }
    }
}

// ── Retirement at merge ──────────────────────────────────────────────────────

const ROTATION_PATCH: &str = "\
diff --git a/src/execution/gates/rotation.rs b/src/execution/gates/rotation.rs
deleted file mode 100644
index 1111111..0000000
--- a/src/execution/gates/rotation.rs
+++ /dev/null
@@ -1,2 +0,0 @@
-pub struct RotationCursor;
-pub fn release_in_turn() {}
";

fn rotation_digest() -> digest::MergeDigest {
    digest::MergeDigest::from_patch(ROTATION_PATCH)
}

/// A merged issue parented to `thread`, with a merged merge request whose
/// commit is `commit`, and its resolution event created at `created_at`.
async fn merged_issue(
    db: &LocalDb,
    number: i64,
    thread: &str,
    commit: Option<&str>,
    created_at: i64,
    text: &str,
) -> PendingEvent {
    let issue = format!("mi-{number}");
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
         VALUES (?1, 'p', ?2, 'Retire rotation', 'merged', ?3, 1, 1)",
        cairn_db::turso::params![issue.as_str(), number, thread],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch,
             target_branch, status, opened_at, updated_at, merged_at, merged_commit, github_pr_url,
             issue_resolution_generation)
         VALUES (?1, ?5, 'p', ?2, 'Retire rotation', 'a', 'main', 'merged', 5, 5, 6, ?3,
             ?4, 0)",
        cairn_db::turso::params![
            format!("mr-{number}"),
            issue.as_str(),
            commit,
            format!("https://github.com/o/r/pull/{number}"),
            format!("j-mi-{number}")
        ],
    )
    .await
    .unwrap();
    insert_event(
        db,
        NewEvent {
            project_id: "p".into(),
            source_uri: format!("cairn://p/prj/{number}"),
            source_kind: events::KIND_ISSUE,
            dedupe_key: format!("issue:{issue}:merged:0"),
            issue_id: Some(issue),
            owner_device_id: A.into(),
            text: text.into(),
            created_at,
        },
    )
    .await
}

fn option_values(question: &DecisionQuestion) -> Vec<String> {
    let QuestionKind::Choice { options, .. } = &question.kind else {
        panic!("a choice question: {question:?}");
    };
    options.iter().map(|option| option.value.clone()).collect()
}

#[tokio::test]
async fn a_tenet_naming_a_deleted_file_is_judged_across_threads_whatever_its_similarity() {
    let db = fixture("evidence-retire-cross-thread.db").await;
    approve(
        &db,
        1,
        "t-design",
        "FARRULE: the fleet queue releases threads in rotation",
    )
    .await;
    let event = merged_issue(&db, 40, "t-other", Some("c0ffee"), 1, "WORK merged").await;
    let fake = Fake::new(A, 1_000, &db)
        .needle("WORK", &[1.0, 0.0, 0.0, 0.0])
        .needle("FARRULE", &at_similarity(KNN_FLOOR - 0.2));
    fake.set_digest(Ok(Some(rotation_digest())));
    assert_eq!(
        worker::process(&fake, &db, &event).await,
        Processed::Done(0)
    );
    assert_eq!(*fake.digest_calls.lock().unwrap(), ["c0ffee".to_string()]);
    let [call] = fake.judges().try_into().unwrap();
    let [question] = call.questions.try_into().unwrap();
    assert_eq!(question.name, "tenet-1", "reached through the deleted name");
    assert_eq!(
        option_values(&question),
        ["supports", "contradicts", "neither", "retires"]
    );
}

#[tokio::test]
async fn a_merge_is_judged_on_its_diff_first_and_a_retirement_is_stored_not_a_support() {
    let db = fixture("evidence-retire-diff-first.db").await;
    let tenet = approve(
        &db,
        1,
        "t-design",
        "The fleet queue releases threads in rotation",
    )
    .await;
    let prose = "Kept the rotation between threads (tenet 1).";
    let event = merged_issue(&db, 41, "t-other", Some("c0ffee"), 1, prose).await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.set_digest(Ok(Some(rotation_digest())));
    fake.set_verdicts(json!([{"tenet": 1, "verdict": "retires", "probability": 0.93}]));
    assert_eq!(
        worker::process(&fake, &db, &event).await,
        Processed::Done(1)
    );

    let [call] = fake.judges().try_into().unwrap();
    assert!(
        call.input.starts_with(judge::DIGEST_HEADING),
        "{}",
        call.input
    );
    let prose_at = call
        .input
        .find(judge::PROSE_HEADING)
        .expect("prose section");
    assert!(call.input[..prose_at].contains("src/execution/gates/rotation.rs (\u{2212}2 lines)"));
    assert!(call.input[prose_at..].contains(prose), "{}", call.input);
    assert!(call.questions[0].instructions.contains("the diff wins"));

    let [row] = stored_evidence(&db).await.try_into().unwrap();
    assert_eq!(
        (row.0.as_str(), row.1.as_str()),
        (tenet.as_str(), "retires")
    );
    let detail: Value = serde_json::from_str(
        &db.query_one("SELECT detail FROM tenet_evidence", (), |row| row.text(0))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(detail["merge_commit"], "c0ffee");
    assert_eq!(detail["pr_url"], "https://github.com/o/r/pull/41");
    assert_eq!(detail["matched_terms"], json!(["rotation"]));
    assert_eq!(
        detail["deleted_files"],
        json!([{"path": "src/execution/gates/rotation.rs", "removed_lines": 2}])
    );
    let view = crate::tenets::get(&db, "p", 1).await.unwrap().unwrap();
    assert_eq!(view.evidence[0].matched_terms, ["rotation"]);
}

#[tokio::test]
async fn retires_is_floored_and_offered_only_beside_a_merged_commit() {
    let db = fixture("evidence-retire-scope.db").await;
    approve(&db, 1, "t-design", "Threads rotate").await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    fake.set_digest(Ok(Some(rotation_digest())));

    // Below the retirement floor, nothing is stored.
    let low = merged_issue(&db, 50, "t-other", Some("c1"), 1, "work").await;
    fake.set_verdicts(
        json!([{"tenet": 1, "verdict": "retires", "probability": RETIRE_FLOOR - 0.01}]),
    );
    assert_eq!(worker::process(&fake, &db, &low).await, Processed::Done(0));

    // A closed issue and an era offer three options and read as prose.
    let closed = add_event(&db, "51", A, "closed work").await;
    let era = insert_event(
        &db,
        NewEvent {
            project_id: "p".into(),
            source_uri: "cairn://p/prj/design/eras/1".into(),
            source_kind: events::KIND_ERA,
            dedupe_key: "era:j-design:1".into(),
            issue_id: None,
            owner_device_id: A.into(),
            text: "era work".into(),
            created_at: 1,
        },
    )
    .await;
    for event in [&closed, &era] {
        worker::process(&fake, &db, event).await;
        let call = fake.judges().pop().unwrap();
        assert_eq!(
            option_values(&call.questions[0]),
            ["supports", "contradicts", "neither"]
        );
        assert_eq!(call.input, event.text);
    }

    // A merge whose commit is not recorded waits, untouched, then is judged
    // on its prose once the wait is over.
    let pending = merged_issue(&db, 52, "t-other", None, 1_000, "prose only").await;
    let judged = fake.judges().len();
    assert!(matches!(
        worker::process(&fake, &db, &pending).await,
        Processed::Deferred(_)
    ));
    assert_eq!(event_row(&db, &pending.id).await.0, "pending");
    assert_eq!(fake.judges().len(), judged, "no judgement while waiting");
    fake.now.store(1_000 + DIGEST_WAIT_SECS, Ordering::SeqCst);
    worker::process(&fake, &db, &pending).await;
    let call = fake.judges().pop().unwrap();
    assert_eq!(
        option_values(&call.questions[0]),
        ["supports", "contradicts", "neither"]
    );
    assert_eq!(call.input, "prose only");
}

/// A `retires` row on `tenet` from merged issue `issue` (its event records
/// the issue), as the worker stores one.
async fn retirement(db: &LocalDb, tenet: &str, issue: &str, number: i64, at: i64, owner: &str) {
    let source = format!("cairn://p/prj/{number}");
    let event = insert_event(
        db,
        NewEvent {
            project_id: "p".into(),
            source_uri: source.clone(),
            source_kind: events::KIND_ISSUE,
            dedupe_key: format!("issue:{issue}:merged:0"),
            issue_id: Some(issue.into()),
            owner_device_id: owner.into(),
            text: "work".into(),
            created_at: at,
        },
    )
    .await;
    let detail = json!({
        "merge_commit": "c0ffee1234567890",
        "pr_url": "https://github.com/o/r/pull/9",
        "matched_terms": ["rotation"],
        "deleted_files": [{"path": "src/execution/gates/rotation.rs", "removed_lines": 484}],
        "removed_symbols": ["RotationCursor"],
    });
    db.execute(
        "INSERT INTO tenet_evidence (id, project_id, tenet_id, event_id, source_uri, sign,
             confidence, model, owner_device_id, evaluated_at, detail)
         VALUES (?1, 'p', ?2, ?3, ?4, 'retires', 0.93, 'm', ?5, ?6, ?7)",
        cairn_db::turso::params![
            stable_id("tenet-evidence", &format!("{tenet}:{source}")),
            tenet,
            event.id.as_str(),
            source.as_str(),
            owner,
            at,
            detail.to_string()
        ],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_tenet_approved_after_the_work_concluded_is_never_asked() {
    let db = fixture("evidence-approved-after.db").await;
    approve(&db, 1, "t-design", "Threads rotate").await;
    db.execute("UPDATE tenets SET answered_at = 5000", ())
        .await
        .unwrap();
    let fake = Fake::new(A, 10_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    let event = add_event(&db, "70", A, "Threads rotate.").await;
    worker::process(&fake, &db, &event).await;
    assert!(fake.judges().is_empty(), "approved at 5000, the work at 1");
}

#[tokio::test]
async fn a_tenet_whose_retirement_stands_is_not_judged_until_it_is_dismissed() {
    let db = fixture("evidence-retired-standing.db").await;
    let tenet = approve(
        &db,
        1,
        "t-design",
        "The fleet queue releases threads in rotation",
    )
    .await;
    approve(&db, 2, "t-design", "Threads have no cap on children").await;
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
         VALUES ('mi', 'p', 60, 'Retire rotation', 'merged', 't-other', 1, 1)",
        (),
    )
    .await
    .unwrap();
    retirement(&db, &tenet, "mi", 60, 1, A).await;
    let fake = Fake::new(A, 1_000, &db).needle("", &[1.0, 0.0, 0.0, 0.0]);
    let judged = |fake: &Fake| -> Vec<String> {
        let call = fake.judges().pop().expect("a judgement");
        call.questions.iter().map(|q| q.name.clone()).collect()
    };

    // Prose written from the stale tenet is not judged against it.
    let stale = add_event(&db, "61", A, "Kept the rotation between threads (tenet 1).").await;
    worker::process(&fake, &db, &stale).await;
    assert_eq!(judged(&fake), ["tenet-2"]);

    db.execute(
        "UPDATE tenet_evidence SET dismissed_at = 2, dismissed_by_thread_id = 't-design',
             dismissed_reason = 'still holds'",
        (),
    )
    .await
    .unwrap();
    let after = add_event(&db, "62", A, "Threads take turns.").await;
    worker::process(&fake, &db, &after).await;
    assert_eq!(
        judged(&fake),
        ["tenet-1", "tenet-2"],
        "a dismissal restores it"
    );
}

#[tokio::test]
async fn a_historical_judgement_sees_only_retirements_standing_before_it() {
    let db = fixture("evidence-retired-as-of.db").await;
    let tenet = approve(&db, 1, "t-design", "Threads rotate").await;
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
         VALUES ('mi', 'p', 60, 'Retire rotation', 'merged', 't-other', 1, 1)",
        (),
    )
    .await
    .unwrap();
    retirement(&db, &tenet, "mi", 60, 100, A).await;
    let as_of = |at: i64, source: &'static str| {
        let db = db.clone();
        async move {
            worker::standing_retirements(&db, "p", Some((at, source)))
                .await
                .unwrap()
        }
    };
    assert!(
        as_of(100, "cairn://p/prj/60").await.is_empty(),
        "a merge's own retirement does not hide it"
    );
    assert!(
        as_of(50, "cairn://p/prj/40").await.is_empty(),
        "nor an earlier merge's"
    );
    assert!(as_of(200, "cairn://p/prj/70").await.contains(&tenet));
    db.execute("UPDATE tenet_evidence SET dismissed_at = 150", ())
        .await
        .unwrap();
    assert!(
        as_of(200, "cairn://p/prj/70").await.is_empty(),
        "dismissed by then"
    );
    assert!(
        as_of(120, "cairn://p/prj/70").await.contains(&tenet),
        "not yet dismissed"
    );
}

#[tokio::test]
async fn one_retirement_wakes_the_proposing_thread_once_after_it_settles() {
    let db = fixture("evidence-retire-wake.db").await;
    let tenet = approve(
        &db,
        1,
        "t-design",
        "The fleet queue releases threads in rotation",
    )
    .await;
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
         VALUES ('mi', 'p', 60, 'Retire rotation', 'merged', 't-other', 1, 1)",
        (),
    )
    .await
    .unwrap();
    retirement(&db, &tenet, "mi", 60, T0, A).await;

    let fake = Fake::new(A, T0 + WAKE_SETTLE_SECS - 1, &db);
    assert_eq!(wake::recheck_contradictions(&fake).await, 0, "not settled");
    fake.now.store(T0 + WAKE_SETTLE_SECS, Ordering::SeqCst);
    assert_eq!(wake::recheck_contradictions(&fake).await, 1);
    assert_eq!(wake::recheck_contradictions(&fake).await, 0, "consumed");

    let [sent] = messages(&db).await.try_into().unwrap();
    assert!(
        sent.starts_with("The merge of cairn://p/prj/60 (https://github.com/o/r/pull/9, commit c0ffee123456) deleted what tenet #1 describes: deleted src/execution/gates/rotation.rs (\u{2212}484 lines); removed RotationCursor; which its text names as rotation."),
        "{sent}"
    );
    assert!(sent.contains("supersedes:[1]"), "{sent}");
    assert!(sent.contains("dismiss:{source, reason}"), "{sent}");
    assert!(consumed_by(&db, "cairn://p/prj/60").await.is_some());
    assert_eq!(*fake.nudges.lock().unwrap(), ["j-design".to_string()]);
}

#[tokio::test]
async fn a_closed_proposers_retirement_reaches_the_merging_issues_thread() {
    let db = fixture("evidence-retire-closed.db").await;
    let tenet = approve(&db, 1, "t-design", "Threads rotate").await;
    db.execute_script(
        "UPDATE threads SET status = 'closed' WHERE id = 't-design';
         INSERT INTO jobs (id, thread_id, project_id, node_name, agent_config_id, status, created_at, updated_at, uri_segment)
           VALUES ('j-other', 't-other', 'p', 'thread', 'thread', 'idle', 1, 1, 'thread');
         INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
           VALUES ('run-other', 'p', 'j-other', 'live', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, parent_thread_id, created_at, updated_at)
           VALUES ('mi', 'p', 61, 'Retire rotation', 'merged', 't-other', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('orphan', 'p', 62, 'No thread', 'merged', 1, 1);",
    )
    .await
    .unwrap();
    let fake = Fake::new(A, T0 + DAY, &db);

    // Neither a contradiction nor a retirement from an issue with no thread
    // has anywhere to go: both stay owed.
    let orphaned = approve(&db, 2, "t-design", "Other rule").await;
    retirement(&db, &orphaned, "orphan", 62, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/1", 0.9, T0, A).await;
    contradiction(&db, &tenet, "cairn://p/prj/2", 0.9, T0, A).await;
    assert_eq!(wake::recheck_contradictions(&fake).await, 0);
    assert_eq!(consumed_by(&db, "cairn://p/prj/62").await, None);

    retirement(&db, &tenet, "mi", 61, T0, A).await;
    assert_eq!(wake::recheck_contradictions(&fake).await, 1);
    let sent = db
        .query_all(
            "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-other')",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let [sent] = sent.try_into().unwrap();
    assert!(
        sent.starts_with("Tenet #1 was proposed by prj/design, which is closed, so this reaches the thread that owns the merging issue."),
        "{sent}"
    );
    assert!(
        sent.contains("only the proposing thread can dismiss"),
        "{sent}"
    );
    assert!(
        consumed_by(&db, "cairn://p/prj/1").await.is_some(),
        "the wake lists the contradictions too"
    );
    assert_eq!(*fake.nudges.lock().unwrap(), ["j-other".to_string()]);
}

#[tokio::test]
async fn a_dismissed_retirement_never_wakes() {
    let db = fixture("evidence-retire-dismissed.db").await;
    let tenet = approve(&db, 1, "t-design", "Threads rotate").await;
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
         VALUES ('mi', 'p', 63, 'Retire rotation', 'merged', 1, 1)",
        (),
    )
    .await
    .unwrap();
    retirement(&db, &tenet, "mi", 63, T0, A).await;
    let dismissed = dismiss_as_proposer(&db, 1, "cairn://p/prj/63").await;
    assert_eq!(dismissed.sign, "retires");
    assert!(!dismissed.already_counted);
    let fake = Fake::new(A, T0 + DAY, &db);
    assert_eq!(wake::recheck_contradictions(&fake).await, 0);
    assert!(messages(&db).await.is_empty());
}

#[tokio::test]
async fn the_evidence_table_takes_retires_with_detail_and_keeps_its_constraints() {
    let db = fixture("evidence-retire-schema.db").await;
    let tenet = approve(&db, 1, "t-design", "Rule").await;
    db.execute(
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
         VALUES ('mi', 'p', 64, 'x', 'merged', 1, 1)",
        (),
    )
    .await
    .unwrap();
    retirement(&db, &tenet, "mi", 64, T0, A).await;
    let duplicate = db
        .execute(
            "INSERT INTO tenet_evidence (id, project_id, tenet_id, event_id, source_uri, sign,
                 confidence, model, owner_device_id, evaluated_at)
             SELECT 'other-id', project_id, tenet_id, event_id, source_uri, 'supports', 0.9, 'm',
                    owner_device_id, evaluated_at FROM tenet_evidence",
            (),
        )
        .await;
    assert!(duplicate.is_err(), "UNIQUE (tenet_id, source_uri) holds");
    let unknown = db
        .execute("UPDATE tenet_evidence SET sign = 'refutes'", ())
        .await;
    assert!(unknown.is_err(), "the sign CHECK holds");
    let index = db
        .query_one(
            "SELECT sql FROM sqlite_schema WHERE name = 'tenet_evidence_unconsumed'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert!(index.contains("'retires'"), "{index}");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM tenet_evidence_events WHERE issue_id = 'mi'"
        )
        .await,
        1
    );
}

/// A replay judges a reworded tenet by the wording in force then, without
/// reading or writing the live vector, cold or warm; and an embedding of the
/// old wording that lands after the rewording is approved is not taken for
/// the new one.
#[tokio::test]
async fn a_replay_embeds_the_old_wording_apart_from_the_live_vector() {
    let db = fixture("evidence-reworded-vectors.db").await;
    let emitter = CapturingEmitter::new();
    let human = cairn_common::identity::PrincipalRef::Human {
        issuer: "https://auth.example".into(),
        subject: "alice".into(),
        organization: None,
    };
    let agent = cairn_common::identity::PrincipalRef::Agent {
        node: "cairn://p/prj/design".into(),
        run_id: None,
    };
    crate::tenets::propose(
        &db,
        &emitter,
        10,
        &crate::tenets::Proposer {
            project_id: "p".into(),
            thread_id: "t-design".into(),
            principal: agent.clone(),
        },
        crate::tenets::Proposal {
            statement: "OLDRULE stands.".into(),
            rationale: None,
            supersedes: Vec::new(),
            origin: crate::tenets::TenetOrigin::Standing,
        },
    )
    .await
    .unwrap();
    let answer = |revision| crate::tenets::Answer {
        verdict: crate::tenets::Verdict::Yes,
        comment: None,
        principal: human.clone(),
        revision,
    };
    crate::tenets::answer(&db, &emitter, 20, "p", 1, answer(1))
        .await
        .unwrap();
    crate::tenets::amend(
        &db,
        &emitter,
        30,
        "p",
        1,
        "t-design",
        &agent,
        crate::tenets::Amendment {
            statement: Some("NEWRULE stands.".into()),
            reason: "renamed".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    crate::tenets::answer(&db, &emitter, 40, "p", 1, answer(2))
        .await
        .unwrap();

    let live = crate::tenets::list(
        &db,
        "p",
        &crate::tenets::TenetFilter {
            statuses: vec![crate::tenets::TenetStatus::Approved],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let then = candidates::approved_as_of(&live, 25);
    assert_eq!(then[0].row.statement, "OLDRULE stands.");
    assert_eq!(live[0].row.statement, "NEWRULE stands.");

    let fake = Fake::new(A, 1_000, &db)
        .needle("OLDRULE", &[1.0, 0.0, 0.0, 0.0])
        .needle("NEWRULE", &[0.0, 1.0, 0.0, 0.0])
        .needle("WORK", &[1.0, 0.0, 0.0, 0.0]);
    let event = add_event(&db, "9", A, "WORK done").await;
    let uri = "cairn://p/prj/tenets/1";
    let near = |views: &[crate::tenets::TenetView], store| {
        let (fake, db, event) = (&fake, &db, &event);
        let views = views.to_vec();
        async move {
            match worker::similarity(fake, db, "prj", &views, event, store).await {
                Ok(similarity) => similarity[uri],
                Err(_) => panic!("similarity failed"),
            }
        }
    };
    let stored = || count(&db, "SELECT COUNT(*) FROM resource_embeddings");

    // Cold: the replay embeds the old wording and saves nothing.
    assert!((near(&then, worker::Store::Discard).await - 1.0).abs() < 1e-5);
    assert_eq!(stored().await, 0);
    // Live evaluation embeds the wording in force and saves it.
    assert!(near(&live, worker::Store::Save).await.abs() < 1e-5);
    assert_eq!(stored().await, 1);
    // Warm: the replay does not take the live vector for the old wording.
    assert!((near(&then, worker::Store::Discard).await - 1.0).abs() < 1e-5);
    let documents = || {
        fake.embed_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, purpose)| *purpose == Purpose::Document)
            .count()
    };
    let before = documents();
    assert!(near(&live, worker::Store::Save).await.abs() < 1e-5);
    assert_eq!(documents(), before, "the live vector stood");

    // An embedding of the old wording landing after the approval is not the
    // new wording's vector.
    crate::embeddings::queries::upsert_resource_embedding_for_text_async(
        &db,
        uri,
        &crate::embeddings::vector::to_bytes(&[1.0, 0.0, 0.0, 0.0]),
        "fake-embed",
        4,
        "OLDRULE stands.",
    )
    .await
    .unwrap();
    assert!(near(&live, worker::Store::Save).await.abs() < 1e-5);
    assert_eq!(documents(), before + 1, "the stale vector was re-embedded");

    // Another machine's vector from before hashed tenet vectors, of the old
    // wording, outlives the approval that deleted only the answering
    // machine's copy: a tenet that was reworded does not take it.
    crate::embeddings::queries::upsert_resource_embedding_async(
        &db,
        uri,
        &crate::embeddings::vector::to_bytes(&[1.0, 0.0, 0.0, 0.0]),
        "fake-embed",
        4,
    )
    .await
    .unwrap();
    assert!(near(&live, worker::Store::Save).await.abs() < 1e-5);
    assert_eq!(
        documents(),
        before + 2,
        "a hashless vector of a reworded tenet was re-embedded"
    );
}
