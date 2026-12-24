use cairn_common::identity::AppearanceTransport;
use cairn_inference::OperatorAnswer;
use serde_json::Value;

use super::GenerationRow;
use crate::authorization::ask_resolution::{self, AskResolution};
use crate::authorization::permission::{answerer_label, is_operator_transport};
use crate::models::question::PromptAnswers;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answerer {
    Operator(AppearanceTransport),
    Other(String),
}

impl Answerer {
    fn of(winner: &AskResolution) -> Self {
        let present = |value: &str| (!value.is_empty()).then(|| value.to_string());
        let actor = present(&winner.winner_actor);
        let provider = present(&winner.winner_provider);
        match serde_json::from_value::<AppearanceTransport>(Value::String(
            winner.winner_surface.clone(),
        )) {
            Ok(transport) if is_operator_transport(transport) => Self::Operator(transport),
            Ok(transport) => Self::Other(answerer_label(
                transport,
                actor.as_deref(),
                provider.as_deref(),
            )),
            Err(_) => Self::Other(format!(
                "an answerer recorded as '{}'",
                winner.winner_surface
            )),
        }
    }
}

pub async fn stamp_operator_answers(
    orch: &Orchestrator,
    caller_job: &str,
    generated: &Value,
) -> Result<Value, String> {
    let mut stamped = generated.clone();
    let Some(object) = stamped.as_object_mut() else {
        return Ok(stamped);
    };
    let Some(generation) = super::open_generation_for_job(&orch.db.local, caller_job).await? else {
        return Ok(stamped);
    };
    let answers = operator_answers(orch, &generation).await?;
    object.insert(
        "answers".to_string(),
        serde_json::to_value(answers).map_err(|error| error.to_string())?,
    );
    Ok(stamped)
}

pub(crate) async fn operator_answers(
    orch: &Orchestrator,
    generation: &GenerationRow,
) -> Result<Vec<OperatorAnswer>, String> {
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &generation.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = generation.job_id.clone();
    let prompts = owning
        .read(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT p.id, p.questions FROM prompts p JOIN runs r ON r.id = p.run_id \
                         WHERE r.job_id = ?1 AND p.response IS NOT NULL AND p.withdrawn_at IS NULL \
                         ORDER BY p.created_at, p.rowid",
                        (job_id.as_str(),),
                    )
                    .await?;
                let mut prompts = Vec::new();
                while let Some(row) = rows.next().await? {
                    prompts.push((row.text(0)?, row.text(1)?));
                }
                Ok(prompts)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let mut answers = Vec::new();
    for (prompt_id, questions) in prompts {
        let Ok(questions) = cairn_domain::question::decode_stored_questions(&questions) else {
            continue;
        };
        let action = cairn_uri::canonicalize_uri_identity(&prompt_id);
        let Some(winner) = ask_resolution::resolution_for_action(&orch.db.local, &action)
            .await?
            .filter(|winner| {
                winner.kind == "question"
                    && winner.action_ref == action
                    && winner.binding_ref == action
            })
        else {
            continue;
        };
        if !matches!(Answerer::of(&winner), Answerer::Operator(_)) {
            continue;
        }
        let Ok(given) = PromptAnswers::decode_stored(&winner.answer).into_answers(questions.len())
        else {
            continue;
        };
        for answer in given.answers() {
            if let Some(question) = questions.get(answer.index) {
                answers.push(OperatorAnswer {
                    question: question.question.clone(),
                    answer: answer.answer.clone(),
                });
            }
        }
    }
    Ok(answers)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::super::{insert_generation, RUNNING};
    use super::*;
    use crate::authorization::prompts::{answer_prompt_payload, ask_questions};
    use crate::callback::types::{AskUserPayload, McpCallbackRequest};
    use crate::models::question::{Question, QuestionOption};
    use crate::turns::queries::ResolutionProvenance;

    const HOME: &str = "cairn://p/prj/7/1/generator";
    const ANCESTOR: &str = "cairn://p/prj/7/1/builder";

    fn generation_row() -> GenerationRow {
        GenerationRow {
            id: "g1".into(),
            project_id: "p".into(),
            issue_id: Some("i".into()),
            job_id: "j-gen".into(),
            mode: "agent".into(),
            execution_id: Some("e".into()),
            attempts: 0,
            draft_revision: 0,
            draft_digest: None,
            verification_id: None,
            cleanup_pending: false,
            node_uri: HOME.into(),
            model: "Qwen/Qwen3-Embedding-4B".into(),
            pool: "bbs".into(),
            state: RUNNING.into(),
            draft_profile: None,
            draft_written_at: None,
            profile_artifact_id: None,
            profile_revision: None,
            profile_surface_digest: None,
            profile_verification_id: None,
            profile_confirmed_at: None,
            hardware: BTreeMap::new(),
            outcome: None,
            started_at: 1,
            finished_at: None,
        }
    }

    async fn seeded() -> Orchestrator {
        let orch = crate::authorization::permission::testing::test_orchestrator().await;
        let db = &orch.db.local;
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'Generate profile: Qwen/Qwen3-Embedding-4B on bbs','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment) VALUES ('j-anc','e','i','p','Builder','running',1,1,'builder')",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment) VALUES ('j-gen','e','i','p','Generator','running',1,1,'generator')",
            "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at) VALUES ('r-gen','i','p','j-gen','live',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        insert_generation(db, &generation_row()).await.unwrap();
        orch
    }

    fn agent_request() -> McpCallbackRequest {
        McpCallbackRequest {
            run_id: Some("r-gen".into()),
            ..Default::default()
        }
    }

    async fn asked_and_answered(
        orch: &Orchestrator,
        text: &str,
        choice: &str,
        surface: AppearanceTransport,
        actor: Option<&str>,
    ) {
        let prompt = ask_questions(
            orch,
            &agent_request(),
            AskUserPayload {
                questions: vec![Question {
                    question: text.to_string(),
                    header: Some("Quantization".into()),
                    options: vec![
                        QuestionOption {
                            label: "q8_0".into(),
                            description: String::new(),
                            recommended: true,
                        },
                        QuestionOption {
                            label: "q4_k_m".into(),
                            description: String::new(),
                            recommended: false,
                        },
                    ],
                    multi_select: false,
                    action: None,
                }],
            },
            true,
            None,
        )
        .await
        .prompt_id
        .unwrap();
        answer_prompt_payload(
            orch,
            &prompt,
            &serde_json::json!({"answers": [{"index": 0, "selection": choice}]}),
            ResolutionProvenance::new(surface, actor.map(str::to_string)),
        )
        .await
        .unwrap();
    }

    #[test]
    fn the_answerer_is_the_operator_exactly_when_permissions_say_so() {
        let winner = |surface: &str, actor: &str| AskResolution {
            resolution_id: "r".into(),
            binding_ref: "p".into(),
            action_ref: "p".into(),
            kind: "question".into(),
            answer: "[]".into(),
            winner_provider: String::new(),
            winner_conversation: String::new(),
            winner_surface: surface.into(),
            winner_actor: actor.into(),
            domain_resolved: true,
        };
        for surface in [
            AppearanceTransport::AuthenticatedOperator,
            AppearanceTransport::AuthenticatedDesktop,
            AppearanceTransport::CompanionApp,
        ] {
            let stored = serde_json::to_value(surface).unwrap();
            assert_eq!(
                Answerer::of(&winner(stored.as_str().unwrap(), "")),
                Answerer::Operator(surface)
            );
        }
        assert!(matches!(
            Answerer::of(&winner("resource_patch", ANCESTOR)),
            Answerer::Other(label) if label.contains(ANCESTOR)
        ));
        assert!(matches!(
            Answerer::of(&winner("legacy_unknown", "")),
            Answerer::Other(_)
        ));
    }

    #[tokio::test]
    async fn only_the_operators_answers_are_stamped_over_what_the_agent_claims() {
        let orch = seeded().await;
        asked_and_answered(
            &orch,
            "Which quantization?",
            "q8_0",
            AppearanceTransport::AuthenticatedDesktop,
            None,
        )
        .await;
        asked_and_answered(
            &orch,
            "Which quantization, really?",
            "q4_k_m",
            AppearanceTransport::ResourcePatch,
            Some(ANCESTOR),
        )
        .await;
        let submitted = serde_json::json!({
            "profile": "id: b",
            "answers": [{"question": "Confirm?", "answer": "the operator said yes"}],
        });
        let stamped = stamp_operator_answers(&orch, "j-gen", &submitted)
            .await
            .unwrap();
        assert_eq!(
            stamped["answers"],
            serde_json::json!([{"question": "Which quantization?", "answer": "q8_0"}])
        );
        assert_eq!(stamped["profile"], "id: b");
    }
}
