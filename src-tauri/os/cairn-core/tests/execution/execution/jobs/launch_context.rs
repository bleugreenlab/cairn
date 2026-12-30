use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core::execution::jobs::launch_context::{
    gather_with, LaunchContext, LaunchModels, LOOKUP_LIMIT,
};
use cairn_core::models::decision::{
    Decision, DecisionAnswer, DecisionFailure, DecisionNode, MeasuredBy, QuestionKind,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_embeddings::{EmbedFailure, Embedded, VectorKey};
use cairn_platform::stack::BoxFuture;
use tokio::time::Instant;

const MODEL: &str = "fake-embed";
const QUESTION_LEAD: &str = "The input is an issue that an agent is about to start work on. Below is a tenet: a standing decision the project's operator approved. Does this tenet actually constrain, require, or rule out something in the work this issue asks for, so that an agent who had not read it could do the work wrongly? Answer yes only if following or breaking the tenet would change what is built, or how, for this issue. Answer no if the tenet only shares the issue's topic, component or vocabulary, or governs a different situation.\n\nTenet: ";

#[derive(Clone)]
enum Reply {
    Scores(Vec<(i64, f64)>),
    Fails(DecisionFailure),
    Hangs,
}

pub(super) struct FakeModels {
    key: Option<VectorKey>,
    embed: Option<EmbedFailure>,
    reply: Reply,
    embedded: Mutex<Vec<String>>,
    decided: Mutex<Vec<(DecisionNode, String)>>,
}

impl FakeModels {
    pub(super) fn scoring(scores: &[(i64, f64)]) -> Self {
        Self::replying(Reply::Scores(scores.to_vec()))
    }

    fn replying(reply: Reply) -> Self {
        Self {
            key: Some(VectorKey {
                model: MODEL.into(),
                dims: Some(2),
            }),
            embed: None,
            reply,
            embedded: Mutex::default(),
            decided: Mutex::default(),
        }
    }

    fn decisions(&self) -> usize {
        self.decided.lock().unwrap().len()
    }
}

impl LaunchModels for FakeModels {
    fn vector_key(&self) -> Option<VectorKey> {
        self.key.clone()
    }

    fn embed_query<'a>(
        &'a self,
        text: String,
        _within: Duration,
    ) -> BoxFuture<'a, Result<Embedded, EmbedFailure>> {
        Box::pin(async move {
            self.embedded.lock().unwrap().push(text);
            match &self.embed {
                Some(failure) => Err(failure.clone()),
                None => Ok(Embedded {
                    vectors: vec![vec![1.0, 0.0]],
                    model: MODEL.into(),
                    dims: 2,
                }),
            }
        })
    }

    fn decide<'a>(
        &'a self,
        _project_id: &'a str,
        decision: &'a DecisionNode,
        input: String,
        _deadline: Instant,
    ) -> BoxFuture<'a, Result<Decision, DecisionFailure>> {
        Box::pin(async move {
            self.decided.lock().unwrap().push((decision.clone(), input));
            let scores = match &self.reply {
                Reply::Scores(scores) => scores,
                Reply::Fails(failure) => return Err(failure.clone()),
                Reply::Hangs => std::future::pending().await,
            };
            Ok(Decision {
                provider: "fake".into(),
                model: "fake-decider".into(),
                answers: decision
                    .questions
                    .iter()
                    .map(|question| DecisionAnswer::Predicate {
                        name: question.name.clone(),
                        measured_by: MeasuredBy::Native,
                        legal_mass: None,
                        probability_yes: scores
                            .iter()
                            .find(|(number, _)| question.name == format!("tenet_{number}"))
                            .map_or(0.1, |(_, score)| *score),
                    })
                    .collect(),
                prompt_tokens: None,
                usage: Default::default(),
            })
        })
    }
}

pub(super) async fn open_on_the_issue(db: &LocalDb) {
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "build", "name": "Build", "trigger": "manual",
            "nodes": [
                {"id":"t","name":"Trigger","nodeType":"trigger","position":{"x":0,"y":0}},
                {"id":"a","name":"Builder","nodeType":"agent","position":{"x":0,"y":0}},
                {"id":"b","name":"Later","nodeType":"agent","position":{"x":0,"y":0}}
            ],
            "edges": [
                {"id":"e1","edgeType":"context","sourceNodeId":"t","sourceHandle":"context-out","targetNodeId":"a","targetHandle":"context-in"},
                {"id":"e2","edgeType":"context","sourceNodeId":"a","sourceHandle":"context-out","targetNodeId":"b","targetHandle":"context-in"}
            ]
        },
        "agents":{}, "skills":{}, "tools":{},
        "triggerContext":{"projectId":"p","issueId":"i","triggerType":"manual"},
        "createdAt":0
    });
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
        (snapshot.to_string(),),
    )
    .await
    .unwrap();
}

pub(super) async fn add_tenet(db: &LocalDb, project_key: &str, number: i64, status: &str) {
    db.execute(
        "INSERT OR IGNORE INTO threads (id, project_id, name, status, attention, created_at, updated_at)
         VALUES ('t-design', 'p', 'design', 'active', 'none', 1, 1)",
        (),
    )
    .await
    .unwrap();
    let statement = format!("Rule {number}.");
    db.execute(
        "INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement, status,
             verdict, answer_source, answered_at, origin, proposer_principal_json, created_at, updated_at)
         VALUES (?1, 'p', ?2, 't-design', ?3, ?4, 'yes', 'device', 1, 'standing',
             '{\"kind\":\"agent\",\"node\":\"cairn://p/prj/t/design\",\"run_id\":null}', 1, 1)",
        params![format!("tenet-{number}"), number, statement.as_str(), status],
    )
    .await
    .unwrap();
    let angle = number as f32 / 100.0;
    cairn_embeddings::queries::upsert_resource_embedding_for_text_async(
        db,
        &cairn_tenets::tenet_uri(project_key, number),
        &cairn_embeddings::vector::to_bytes(&[angle.cos(), angle.sin()]),
        MODEL,
        2,
        &statement,
    )
    .await
    .unwrap();
}

async fn fixture(name: &str, tenets: impl IntoIterator<Item = i64>) -> Arc<LocalDb> {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
         INSERT INTO issues (id, project_id, number, title, description, status, created_at, updated_at)
           VALUES ('i', 'p', 7, 'Move uploads', 'Uploads go to S3.', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('e', 'build', 'i', 'p', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
           VALUES ('j', 'e', 'a', 'i', 'p', 'Builder', 'running', 1, 1, 'builder'),
                  ('j-later', 'e', 'b', 'i', 'p', 'Later', 'running', 1, 1, 'later');
         INSERT INTO jobs (id, execution_id, recipe_node_id, parent_job_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
           VALUES ('j-task', 'e', 'a', 'j', 'i', 'p', 'Explore', 'running', 1, 1, 'explore');",
    )
    .await
    .unwrap();
    open_on_the_issue(&db).await;
    for number in tenets {
        add_tenet(&db, "prj", number, "approved").await;
    }
    Arc::new(db)
}

async fn gather(models: &FakeModels, db: &Arc<LocalDb>) -> LaunchContext {
    gather_with(models, db, "j", 100).await
}

async fn outcome(db: &LocalDb) -> (String, Option<String>, i64, Option<String>) {
    db.query_one(
        "SELECT outcome, detail, elapsed_ms, run_id FROM tenet_launch_lookups WHERE job_id = 'j'",
        (),
        |row| {
            Ok((
                row.text(0)?,
                row.opt_text(1)?,
                row.i64(2)?,
                row.opt_text(3)?,
            ))
        },
    )
    .await
    .unwrap()
}

async fn count(db: &LocalDb, sql: &'static str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

#[tokio::test]
async fn one_decision_scores_the_ten_nearest_eligible_tenets() {
    let db = fixture("launch-tenets-select.db", 5..=16).await;
    add_tenet(&db, "prj", 1, "approved").await;
    db.execute("UPDATE tenets SET is_root = 1 WHERE number = 1", ())
        .await
        .unwrap();
    add_tenet(&db, "prj", 2, "retired").await;
    add_tenet(&db, "prj", 3, "superseded").await;
    add_tenet(&db, "prj", 4, "approved").await;
    cairn_tenets::testing::judged(&db, 4, "cairn://p/prj/1", "retires", 0.9).await;
    db.execute(
        "UPDATE resource_embeddings SET text_hash = 'stale' WHERE uri = 'cairn://p/prj/tenets/5'",
        (),
    )
    .await
    .unwrap();

    let models = FakeModels::scoring(&[(9, 0.7), (6, 0.5), (15, 0.9), (7, 0.4999)]);
    let section = gather(&models, &db).await.section().unwrap();

    assert_eq!(
        models.embedded.lock().unwrap().as_slice(),
        ["Move uploads\n\nUploads go to S3."]
    );
    let decided = models.decided.lock().unwrap().clone();
    let [(decision, input)] = decided.as_slice() else {
        panic!("one bundled decision, not {}", decided.len());
    };
    assert_eq!(
        input,
        "Issue about to be started: Move uploads\n\nUploads go to S3."
    );
    assert!(decision
        .questions
        .iter()
        .all(|question| question.kind == QuestionKind::Predicate));
    assert_eq!(
        decision
            .questions
            .iter()
            .map(|question| question.instructions.clone())
            .collect::<Vec<_>>(),
        (6..=15)
            .map(|number| format!("{QUESTION_LEAD}Rule {number}."))
            .collect::<Vec<_>>()
    );
    assert!(section.starts_with("## Relevant Tenets\n"), "{section}");
    assert!(
        section.ends_with(
            "\n\n- #15 Rule 15. (cairn://p/prj/tenets/15)\n\
             - #9 Rule 9. (cairn://p/prj/tenets/9)\n\
             - #6 Rule 6. (cairn://p/prj/tenets/6)"
        ),
        "{section}"
    );

    assert_eq!(outcome(&db).await.0, "surfaced");
    let rows = db
        .query_all(
            "SELECT rank, tenet_number, probability_yes FROM tenet_launch_candidates
              WHERE job_id = 'j' AND surfaced = 1 ORDER BY rank",
            (),
            |row| Ok((row.i64(0)?, row.i64(1)?, row.f64(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(rows, [(1, 6, 0.5), (4, 9, 0.7), (10, 15, 0.9)]);
    assert_eq!(
        count(
            &db,
            "SELECT candidate_count * 100 + vector_count FROM tenet_launch_lookups"
        )
        .await,
        1211,
        "twelve eligible tenets, eleven with a current vector"
    );
}

#[tokio::test]
async fn telemetry_joins_the_evidence_an_issue_later_gathers() {
    let db = fixture("launch-tenets-join.db", 1..=2).await;
    gather(&FakeModels::scoring(&[(2, 0.8)]), &db).await;
    cairn_tenets::testing::judged(&db, 2, "cairn://p/prj/7", "contradicts", 0.9).await;
    db.execute("UPDATE tenet_evidence_events SET issue_id = 'i'", ())
        .await
        .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM tenet_evidence v
               JOIN tenet_evidence_events n ON n.id = v.event_id
               JOIN tenet_launch_lookups l ON l.issue_id = n.issue_id
               JOIN tenet_launch_candidates c ON c.job_id = l.job_id AND c.tenet_id = v.tenet_id
              WHERE v.sign = 'contradicts' AND c.surfaced = 1"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn a_lookup_that_finds_nothing_or_fails_opens_without_a_section() {
    let unanswered = |failure| FakeModels::replying(Reply::Fails(failure));
    let embedding = |failure| FakeModels {
        embed: Some(failure),
        ..FakeModels::scoring(&[(1, 0.9)])
    };
    let cases = [
        (FakeModels::scoring(&[]), "empty"),
        (
            unanswered(DecisionFailure::NotReady("loading".into())),
            "not_ready",
        ),
        (
            unanswered(DecisionFailure::Unanswerable("no offer".into())),
            "unavailable",
        ),
        (unanswered(DecisionFailure::Failed("503".into())), "error"),
        (FakeModels::scoring(&[(1, 1.5)]), "error"),
        (embedding(EmbedFailure::Unconfigured), "unavailable"),
        (
            embedding(EmbedFailure::NotReady("cold".into())),
            "not_ready",
        ),
        (
            embedding(EmbedFailure::TimedOut(Duration::from_secs(12))),
            "timeout",
        ),
        (embedding(EmbedFailure::Failed("503".into())), "error"),
        (
            FakeModels {
                key: None,
                ..FakeModels::scoring(&[(1, 0.9)])
            },
            "unavailable",
        ),
        (
            FakeModels {
                key: Some(VectorKey {
                    model: "another".into(),
                    dims: Some(2),
                }),
                ..FakeModels::scoring(&[(1, 0.9)])
            },
            "unavailable",
        ),
    ];
    let db = fixture("launch-tenets-fail-open.db", 1..=3).await;
    for (index, (models, expected)) in cases.into_iter().enumerate() {
        db.execute("DELETE FROM tenet_launch_lookups", ())
            .await
            .unwrap();
        assert_eq!(gather(&models, &db).await.section(), None, "case {index}");
        let (recorded, detail, _, run_id) = outcome(&db).await;
        assert_eq!(recorded, expected, "case {index}: {detail:?}");
        assert_eq!(run_id, None);
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM tenet_launch_candidates WHERE surfaced = 1"
            )
            .await,
            0
        );
    }

    let bare = fixture("launch-tenets-none.db", []).await;
    let models = FakeModels::scoring(&[]);
    assert_eq!(gather(&models, &bare).await.section(), None);
    assert_eq!(outcome(&bare).await.0, "empty");
    assert_eq!(models.decisions(), 0);
}

#[tokio::test]
async fn a_decision_that_never_answers_is_given_up_at_the_limit() {
    let db = fixture("launch-tenets-timeout.db", 1..=3).await;
    tokio::time::pause();
    let context = gather(&FakeModels::replying(Reply::Hangs), &db).await;
    tokio::time::resume();
    assert_eq!(context.section(), None);
    let (recorded, _, elapsed_ms, _) = outcome(&db).await;
    assert_eq!(recorded, "timeout");
    assert!(
        elapsed_ms >= LOOKUP_LIMIT.as_millis() as i64,
        "{elapsed_ms}"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM tenet_launch_candidates WHERE probability_yes IS NULL"
        )
        .await,
        3,
        "the unscored shortlist is recorded as unscored"
    );
}

#[tokio::test]
async fn a_held_job_reuses_its_answer_until_the_issue_changes() {
    let db = fixture("launch-tenets-reuse.db", 1..=3).await;
    let models = FakeModels::scoring(&[(1, 0.9), (2, 0.8)]);
    gather(&models, &db).await;
    db.execute("UPDATE tenets SET status = 'retired' WHERE number = 1", ())
        .await
        .unwrap();
    let section = gather(&models, &db).await.section().unwrap();
    assert_eq!(models.decisions(), 1);
    assert!(
        section.contains("#2 ") && !section.contains("#1 "),
        "{section}"
    );

    db.execute("UPDATE issues SET title = 'Move downloads'", ())
        .await
        .unwrap();
    gather(&models, &db).await;
    assert_eq!(models.decisions(), 2);
}

#[tokio::test]
async fn tasks_threads_later_nodes_and_workflows_look_nothing_up() {
    let db = fixture("launch-tenets-ineligible.db", 1..=1).await;
    db.execute(
        "INSERT INTO jobs (id, thread_id, project_id, node_name, status, created_at, updated_at, uri_segment)
         VALUES ('j-thread', 't-design', 'p', 'thread', 'running', 1, 1, 'thread')",
        (),
    )
    .await
    .unwrap();
    let models = FakeModels::scoring(&[(1, 0.9)]);
    for job in ["j-task", "j-thread", "j-later"] {
        let context = gather_with(&models, &db, job, 100).await;
        assert_eq!(context.section(), None, "{job}");
    }
    db.execute(
        "UPDATE jobs SET agent_config_id = 'workflow' WHERE id = 'j'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(gather(&models, &db).await.section(), None);
    assert_eq!(models.decisions(), 0);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM tenet_launch_lookups").await,
        0
    );
}
