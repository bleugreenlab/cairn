use cairn_common::identity::AppearanceTransport;
use cairn_core::authorization::ask_resolution::AskResolution;
use cairn_core::internal::orchestrator::inference_generate::GenerationRow;
use cairn_core::internal::orchestrator::Orchestrator;
use std::collections::BTreeMap;

use cairn_core::authorization::prompts::{answer_prompt_payload, ask_questions};
use cairn_core::internal::callback::types::{AskUserPayload, McpCallbackRequest};
use cairn_core::internal::orchestrator::inference_generate::answers::*;
use cairn_core::internal::orchestrator::inference_generate::{insert_generation, RUNNING};
use cairn_core::models::question::{Question, QuestionOption};
use cairn_core::turns::queries::ResolutionProvenance;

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
    let orch = cairn_core::authorization::permission::testing::test_orchestrator().await;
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
