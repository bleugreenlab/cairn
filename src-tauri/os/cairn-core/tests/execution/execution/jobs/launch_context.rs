use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core::execution::jobs::launch_context::{
    gather_with, LaunchContext, LaunchModels, SkillText, LOOKUP_LIMIT,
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
const SKILL_QUESTION_LEAD: &str = "The input is an issue that an agent is about to start work on. Below is the description of a skill: a written guide the agent can open before starting. Does this skill cover a specialized procedure, craft bar, or domain workflow that this issue actually calls for, so reading it would materially improve how the agent executes the task? Answer no if it only shares broad vocabulary or applies to a different domain.\n\nSkill: ";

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
    skills: Result<Vec<SkillText>, String>,
    skill_scores: Vec<(String, f64)>,
    skill_reply: Option<Reply>,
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
            skills: Ok(Vec::new()),
            skill_scores: Vec::new(),
            skill_reply: None,
            embedded: Mutex::default(),
            decided: Mutex::default(),
        }
    }

    pub(super) fn offering(mut self, skills: Vec<SkillText>, scores: &[(&str, f64)]) -> Self {
        self.skills = Ok(skills);
        self.skill_scores = scores
            .iter()
            .map(|(id, score)| (format!("skill_{}", id.replace('-', "_")), *score))
            .collect();
        self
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
            let about_skills = decision.questions[0].name.starts_with("skill_");
            let reply = match &self.skill_reply {
                Some(reply) if about_skills => reply,
                _ if about_skills => &Reply::Scores(Vec::new()),
                _ => &self.reply,
            };
            let scores = match reply {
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
                            .map(|(_, score)| *score)
                            .or_else(|| {
                                let mut scores = self.skill_scores.iter();
                                Some(scores.find(|(name, _)| *name == question.name)?.1)
                            })
                            .unwrap_or(0.1),
                    })
                    .collect(),
                prompt_tokens: None,
                usage: Default::default(),
            })
        })
    }

    fn on_demand_skills<'a>(
        &'a self,
        _project_id: &'a str,
    ) -> BoxFuture<'a, Result<Vec<SkillText>, String>> {
        Box::pin(async move { self.skills.clone() })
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

pub(super) fn skill(id: &str, description: &str) -> SkillText {
    SkillText {
        id: id.into(),
        description: description.into(),
    }
}

fn numbered_skills(numbers: impl IntoIterator<Item = usize>) -> Vec<SkillText> {
    numbers
        .into_iter()
        .map(|number| skill(&format!("craft-{number:02}"), &format!("Craft {number}.")))
        .collect()
}

async fn embed_skill(db: &LocalDb, id: &str, text: &str, angle: f32) {
    cairn_embeddings::queries::upsert_resource_embedding_for_text_async(
        db,
        &format!("cairn://skills/{id}"),
        &cairn_embeddings::vector::to_bytes(&[angle.cos(), angle.sin()]),
        MODEL,
        2,
        text,
    )
    .await
    .unwrap();
}

async fn skill_outcome(db: &LocalDb) -> (String, Option<i64>, Option<String>) {
    db.query_one(
        "SELECT outcome, candidate_count, shortlist_mode FROM skill_launch_lookups WHERE job_id = 'j'",
        (),
        |row| Ok((row.text(0)?, row.opt_i64(1)?, row.opt_text(2)?)),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn twenty_skills_are_scored_directly_and_the_five_most_probable_are_shown() {
    let db = fixture("launch-skills-direct.db", []).await;
    let scores = [
        ("craft-01", 0.6999),
        ("craft-02", 0.70),
        ("craft-03", 0.95),
        ("craft-04", 0.71),
        ("craft-05", 0.9),
        ("craft-06", 0.8),
        ("craft-20", 0.75),
    ];
    let models = FakeModels::scoring(&[]).offering(numbered_skills(1..=20), &scores);
    let section = gather(&models, &db).await.section().unwrap();
    assert!(section.starts_with("## Relevant Skills\n"), "{section}");
    assert!(
        section.ends_with(
            "\n\n- `cairn://skills/craft-03`: Craft 3.\n\
             - `cairn://skills/craft-05`: Craft 5.\n\
             - `cairn://skills/craft-06`: Craft 6.\n\
             - `cairn://skills/craft-20`: Craft 20.\n\
             - `cairn://skills/craft-04`: Craft 4."
        ),
        "{section}"
    );

    let decided = models.decided.lock().unwrap().clone();
    let [(decision, input)] = decided.as_slice() else {
        panic!("one bundled decision, not {}", decided.len());
    };
    assert_eq!(
        input,
        "Issue about to be started: Move uploads\n\nUploads go to S3."
    );
    assert_eq!(
        serde_json::to_value(&decision.models).unwrap(),
        serde_json::json!(["inference/openjev/OpenJev-1.1"]),
        "the floor holds only for the model it was measured on"
    );
    assert_eq!(decision.questions.len(), 20);
    assert_eq!(
        decision.questions[0].instructions,
        format!("{SKILL_QUESTION_LEAD}craft-01: Craft 1.")
    );
    assert_eq!(models.embedded.lock().unwrap().len(), 0);
    assert_eq!(
        skill_outcome(&db).await,
        ("surfaced".into(), Some(20), Some("all".into()))
    );
    let rows = db
        .query_all(
            "SELECT rank, skill_id, probability_yes FROM skill_launch_candidates
              WHERE surfaced = 1 ORDER BY rank",
            (),
            |row| Ok((row.i64(0)?, row.text(1)?, row.f64(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        [(3, 0.95), (4, 0.71), (5, 0.9), (6, 0.8), (20, 0.75)].map(|(rank, score)| (
            rank,
            format!("craft-{rank:02}"),
            score
        ))
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM skill_launch_candidates WHERE probability_yes IS NOT NULL"
        )
        .await,
        20
    );
}

#[tokio::test]
async fn more_than_twenty_skills_are_shortlisted_by_meaning_and_wording_together() {
    let db = fixture("launch-skills-shortlist.db", 1..=1).await;
    let mut skills = numbered_skills(1..=22);
    skills.push(skill("craft-23", "Uploading files."));
    for (index, skill) in skills.iter().enumerate() {
        let text = if index == 0 {
            "An older description."
        } else {
            skill.description.as_str()
        };
        embed_skill(&db, &skill.id, text, index as f32 / 100.0).await;
    }
    let models = FakeModels::scoring(&[(1, 0.9)]).offering(skills, &[("craft-23", 0.9)]);
    let section = gather(&models, &db).await.section().unwrap();
    assert!(section.contains("cairn://skills/craft-23"), "{section}");
    let decided = models.decided.lock().unwrap().clone();
    let asked: Vec<_> = decided[1]
        .0
        .questions
        .iter()
        .map(|question| question.name.clone())
        .collect();
    let expected: Vec<_> = (2..=9)
        .chain([23])
        .chain(10..=20)
        .map(|number| format!("skill_craft_{number:02}"))
        .collect();
    assert_eq!(
        asked, expected,
        "the wording match rises from last by vector, and a stale vector counts for nothing"
    );
    assert_eq!(
        models.embedded.lock().unwrap().len(),
        1,
        "the tenet lookup's query vector is reused"
    );
    assert_eq!(
        skill_outcome(&db).await,
        ("surfaced".into(), Some(23), Some("rrf_20".into()))
    );
}

#[tokio::test]
async fn skills_without_a_usable_vector_are_shortlisted_by_wording() {
    let db = fixture("launch-skills-lexical.db", []).await;
    let mut skills = numbered_skills(1..=22);
    skills.push(skill("craft-23", "Uploading files."));
    let lexical = |key: Option<VectorKey>| FakeModels {
        key,
        ..FakeModels::scoring(&[]).offering(skills.clone(), &[("craft-23", 0.9)])
    };
    let any_width = Some(VectorKey {
        model: MODEL.into(),
        dims: None,
    });
    for stored in ["none", "stale", "another width"] {
        match stored {
            "stale" => embed_skill(&db, "craft-22", "An older description.", 0.0).await,
            "another width" => cairn_embeddings::queries::upsert_resource_embedding_for_text_async(
                &db,
                "cairn://skills/craft-22",
                &cairn_embeddings::vector::to_bytes(&[1.0, 0.0, 0.0]),
                MODEL,
                3,
                "Craft 22.",
            )
            .await
            .unwrap(),
            _ => {}
        }
        db.execute("DELETE FROM skill_launch_lookups", ())
            .await
            .unwrap();
        let models = lexical(any_width.clone());
        let section = gather(&models, &db).await.section().unwrap();
        assert!(section.contains("cairn://skills/craft-23"), "{section}");
        let decided = models.decided.lock().unwrap().clone();
        let asked: Vec<_> = decided[0]
            .0
            .questions
            .iter()
            .map(|question| question.name.clone())
            .collect();
        let expected: Vec<_> = std::iter::once(23)
            .chain(1..=19)
            .map(|number| format!("skill_craft_{number:02}"))
            .collect();
        assert_eq!(asked, expected, "{stored}");
        assert_eq!(
            skill_outcome(&db).await,
            ("surfaced".into(), Some(23), Some("rrf_20".into()))
        );
    }

    for (models, outcome) in [
        (lexical(None), "unavailable"),
        (
            FakeModels {
                embed: Some(EmbedFailure::NotReady("cold".into())),
                ..lexical(any_width)
            },
            "not_ready",
        ),
    ] {
        db.execute("DELETE FROM skill_launch_lookups", ())
            .await
            .unwrap();
        assert_eq!(gather(&models, &db).await.section(), None);
        assert_eq!(models.decisions(), 0, "an unembedded query is not scored");
        assert_eq!(
            skill_outcome(&db).await,
            (outcome.into(), Some(23), Some("rrf_20".into()))
        );
    }
}

#[tokio::test]
async fn a_failed_skill_lookup_never_drops_the_tenets() {
    let db = fixture("launch-skills-fail-open.db", 1..=1).await;
    let failing = |failure| FakeModels {
        skill_reply: Some(Reply::Fails(failure)),
        ..FakeModels::scoring(&[(1, 0.9)]).offering(numbered_skills(1..=2), &[])
    };
    let cases = [
        (
            FakeModels::scoring(&[(1, 0.9)]).offering(numbered_skills(1..=2), &[]),
            ("empty", Some(2), Some("all")),
        ),
        (FakeModels::scoring(&[(1, 0.9)]), ("empty", Some(0), None)),
        (
            failing(DecisionFailure::NotReady("loading".into())),
            ("not_ready", Some(2), Some("all")),
        ),
        (
            failing(DecisionFailure::Unanswerable("no offer".into())),
            ("unavailable", Some(2), Some("all")),
        ),
        (
            failing(DecisionFailure::Failed("503".into())),
            ("error", Some(2), Some("all")),
        ),
        (
            FakeModels::scoring(&[(1, 0.9)]).offering(numbered_skills(1..=2), &[("craft-02", 1.5)]),
            ("error", Some(2), Some("all")),
        ),
        (
            FakeModels {
                skills: Err("unreadable library".into()),
                ..FakeModels::scoring(&[(1, 0.9)])
            },
            ("error", None, None),
        ),
    ];
    for (index, (models, (outcome, candidates, mode))) in cases.into_iter().enumerate() {
        db.execute_script("DELETE FROM tenet_launch_lookups; DELETE FROM skill_launch_lookups;")
            .await
            .unwrap();
        let section = gather(&models, &db).await.section().unwrap();
        assert!(
            section.starts_with("## Relevant Tenets\n") && !section.contains("## Relevant Skills"),
            "case {index}: {section}"
        );
        assert_eq!(
            skill_outcome(&db).await,
            (outcome.into(), candidates, mode.map(str::to_string)),
            "case {index}"
        );
    }
}

#[tokio::test]
async fn skills_get_only_the_time_the_tenets_leave() {
    let db = fixture("launch-skills-budget.db", 1..=1).await;
    let offered = |reply, skill_reply| FakeModels {
        skill_reply,
        ..FakeModels::replying(reply).offering(numbered_skills(1..=2), &[("craft-01", 0.9)])
    };

    let slow = offered(Reply::Scores(vec![(1, 0.9)]), Some(Reply::Hangs));
    tokio::time::pause();
    let section = gather(&slow, &db).await.section();
    tokio::time::resume();
    assert!(section.unwrap().starts_with("## Relevant Tenets\n"));
    assert_eq!(
        skill_outcome(&db).await,
        ("timeout".into(), Some(2), Some("all".into()))
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM skill_launch_candidates WHERE probability_yes IS NULL"
        )
        .await,
        2
    );

    db.execute_script("DELETE FROM tenet_launch_lookups; DELETE FROM skill_launch_lookups;")
        .await
        .unwrap();
    let spent = offered(Reply::Hangs, None);
    tokio::time::pause();
    let section = gather(&spent, &db).await.section();
    tokio::time::resume();
    assert_eq!(section, None);
    assert_eq!(outcome(&db).await.0, "timeout");
    assert_eq!(
        skill_outcome(&db).await,
        ("skipped_budget".into(), None, None)
    );
    assert_eq!(spent.decisions(), 1, "only the tenets were asked about");
}

#[tokio::test]
async fn a_held_job_reuses_its_skill_answer_until_the_issue_changes() {
    let db = fixture("launch-skills-reuse.db", []).await;
    let scores = [("craft-01", 0.9), ("craft-02", 0.8)];
    let first = FakeModels::scoring(&[]).offering(numbered_skills(1..=2), &scores);
    gather(&first, &db).await;
    let later = FakeModels::scoring(&[]).offering(numbered_skills(2..=3), &scores);
    let section = gather(&later, &db).await.section().unwrap();
    assert_eq!(later.decisions(), 0);
    assert!(
        section.contains("craft-02") && !section.contains("craft-01"),
        "{section}"
    );
    db.execute("UPDATE issues SET title = 'Move downloads'", ())
        .await
        .unwrap();
    gather(&later, &db).await;
    assert_eq!(later.decisions(), 1);
}

#[tokio::test]
async fn a_skill_attached_to_the_execution_is_not_a_candidate() {
    use cairn_core::models::{
        ExecutionGraphSpec, ExecutionProvenance, ExecutionSnapshot, ExecutionSource,
        RecipeSnapshot, RequestedExecution, ResolvedExecution, TriggerContext, TriggerType,
    };

    let db = fixture("launch-skills-pinned.db", []).await;
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("skills/craft-01");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("SKILL.md"),
        "---\nname: craft-01\ndescription: Craft 1.\n---\n\nBody",
    )
    .unwrap();
    let (pin, package) = cairn_config::skills::capture_execution_skill(
        &cairn_config::library::LibraryRoots::workspace(home.path()),
        "craft-01",
        ExecutionSource::Preset,
    )
    .unwrap();
    let (settings, recipe) = ExecutionGraphSpec::compiled_for_test(
        "Report",
        serde_json::json!({"deliver": "report", "skills": ["craft-01"]}),
    );
    let mut snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: "report".into(),
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        TriggerContext {
            issue_id: Some("i".into()),
            project_id: "p".into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    snapshot.provenance = Some(ExecutionProvenance {
        requested: RequestedExecution {
            preset: Some("report".into()),
            ..Default::default()
        },
        resolved: ResolvedExecution::Declarative {
            allocator_version: "execution-contract-v1".into(),
            features: None,
            score: None,
            tier: None,
            effort: None,
            skills_pinned: vec![pin],
            settings: Box::new(settings),
        },
    });
    snapshot
        .pinned_skill_packages
        .insert("craft-01".into(), package);
    let owner = snapshot.declarative_owner().unwrap().to_owned();
    let (requested, resolved) =
        cairn_db::execution_provenance::encode(snapshot.provenance.as_ref().unwrap()).unwrap();
    db.execute(
        "UPDATE executions SET snapshot = ?1, requested = ?2, resolved = ?3 WHERE id = 'e'",
        params![snapshot.to_json().unwrap(), requested, resolved],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET recipe_node_id = ?1 WHERE id = 'j'",
        (owner,),
    )
    .await
    .unwrap();

    let models = FakeModels::scoring(&[]).offering(
        numbered_skills(1..=2),
        &[("craft-01", 0.9), ("craft-02", 0.8)],
    );
    let section = gather(&models, &db).await.section().unwrap();
    assert!(
        section.contains("craft-02") && !section.contains("craft-01"),
        "{section}"
    );
    assert_eq!(
        skill_outcome(&db).await,
        ("surfaced".into(), Some(1), Some("all".into()))
    );
}
