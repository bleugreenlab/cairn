use cairn_common::identity::AppearanceTransport;
use cairn_core::internal::orchestrator::inference_records::GenerationRow;
use cairn_inference::OperatorAnswer;
use serde_json::Value;

use cairn_core::authorization::ask_resolution::{self, AskResolution};
use cairn_core::authorization::permission::{answerer_label, is_operator_transport};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::question::PromptAnswers;
use cairn_core_base::storage::RowExt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answerer {
    Operator(AppearanceTransport),
    Other(String),
}

impl Answerer {
    #[doc(hidden)]
    pub fn of(winner: &AskResolution) -> Self {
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
    let Some(generation) =
        cairn_core::internal::orchestrator::inference_records::open_generation_for_job(
            &orch.db.local,
            caller_job,
        )
        .await?
    else {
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
