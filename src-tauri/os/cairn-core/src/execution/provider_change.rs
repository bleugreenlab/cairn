use cairn_models::interface::{ModelScope, Models, OfferQuery};
use cairn_models::types::catalog::VerbKind;

use crate::models::{Model, ModelSelection, SessionStatus};
use crate::orchestrator::Orchestrator;
use crate::sessions::queries::RotationCommit;
use cairn_core_base::storage::LocalDb;

pub fn resolve_model_edit(
    orch: &Orchestrator,
    project_id: Option<&str>,
    provider: Option<&str>,
    requested: &str,
) -> Result<ModelSelection, String> {
    let scope = ModelScope {
        project_id: project_id.filter(|id| !id.is_empty()).map(str::to_string),
    };
    let catalog = orch
        .catalog(&scope)
        .map_err(|error| format!("the model catalog is unavailable: {error}"))?;
    let refusal = match catalog.pinned_offer(OfferQuery {
        requested: Some(requested),
        provider,
        ..OfferQuery::new(VerbKind::Session)
    }) {
        Ok(offer) => return Ok(ModelSelection::new(offer.provider, Model::new(offer.model))),
        Err(refusal) => refusal,
    };
    let name = requested.trim();
    let pool = orch
        .effective_models(scope.project_id.as_deref())
        .or_else(|_| orch.effective_models(None))
        .ok()
        .and_then(|models| {
            [Some(name), name.split_once('/').map(|(_, rest)| rest)]
                .into_iter()
                .flatten()
                .find(|id| models.pool(id).is_some())
                .map(str::to_string)
        });
    Err(match pool {
        Some(pool) => format!(
            "'{name}' names the pool '{pool}', and a model edit pins one model: name it as \
             provider/model (for example claude/opus), or edit the agent's allotment \
             (snapshot: {{models: [...]}}) to have it select within pools"
        ),
        None => refusal.to_string(),
    })
}

pub async fn apply_for_job(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    to_backend: &str,
    model: Option<&str>,
) -> Result<bool, String> {
    let open_session = match db
        .query_opt_text(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| format!("Failed to read the job's current session: {error}"))?
    {
        Some(session_id) => Some(crate::sessions::queries::get(db, &session_id).await?),
        None => None,
    };

    let Some(session) = open_session.filter(|session| {
        session.status == SessionStatus::Open && !session.backend.eq_ignore_ascii_case(to_backend)
    }) else {
        set_job_model(db, job_id, model).await?;
        return Ok(false);
    };

    let active_run_id = db
        .query_text(
            "SELECT id FROM runs WHERE job_id = ?1 AND status IN ('starting', 'live')
             ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| format!("Failed to resolve the job's live run: {error}"))?;
    let latest_run_id = db
        .query_text(
            "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
            (job_id.to_string(),),
        )
        .await
        .map_err(|error| format!("Failed to resolve the job's latest run: {error}"))?;

    let _successor = crate::sessions::queries::rotate_job_session_with_backend(
        db,
        &session,
        job_id,
        to_backend,
        crate::sessions::queries::RotationReason::ProviderChange,
        Some(RotationCommit::provider_change(
            &session.backend,
            to_backend,
            model,
            active_run_id.clone().or_else(|| latest_run_id.clone()),
        )),
        orch.services.emitter.as_ref(),
    )
    .await?;

    if let Some(run_id) = active_run_id.as_deref() {
        crate::orchestrator::lifecycle::stop_active_turn_for_run(
            orch,
            run_id,
            crate::orchestrator::lifecycle::ExternalStop::ProviderChange,
        );
        if let Err(error) = crate::orchestrator::lifecycle::kill_session_with_reason(
            orch,
            run_id,
            "provider_change",
            crate::orchestrator::lifecycle::TerminalPolicy::Keep,
        ) {
            log::warn!(
                "Provider change for job {job_id} committed, but tearing down run {run_id} failed: {error}"
            );
        }
    }

    Ok(true)
}

async fn set_job_model(db: &LocalDb, job_id: &str, model: Option<&str>) -> Result<(), String> {
    let Some(model) = model else {
        return Ok(());
    };
    let job_id = job_id.to_string();
    let model = model.to_string();
    db.write(|conn| {
        let job_id = job_id.clone();
        let model = model.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE jobs SET model = ?1, updated_at = ?2 WHERE id = ?3",
                cairn_db::turso::params![
                    model.as_str(),
                    chrono::Utc::now().timestamp(),
                    job_id.as_str()
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("Failed to update the job's model: {error}"))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use cairn_models::types::catalog::{
        claude_models, DiscoveredModel, ProviderModelCatalog, ServedVerb, Wire,
    };
    use std::sync::Arc;

    pub(crate) const QWEN_SLUG: &str = "qwen/qwen3.6-35b-a3b";
    pub(crate) const QWEN_LOCAL: &str = "Qwen/Qwen3.6-35B-A3B";

    fn chat(id: &str, slug: &str) -> DiscoveredModel {
        let mut model = claude_models().remove(0);
        model.id = id.to_string();
        model.model = id.to_string();
        model.display_name = id.to_string();
        model.canonical_slug = Some(slug.to_string());
        model.serves = Some(ServedVerb::conversation(Wire::OpenAiChatCompletions));
        model
    }

    pub(crate) async fn seed_edit_catalog(orch: &Orchestrator) {
        crate::fleet::models::tests::seed_catalog_placement(orch, QWEN_LOCAL).await;
        for (backend, models) in [
            ("claude", claude_models()),
            ("openrouter", vec![chat(QWEN_SLUG, QWEN_SLUG)]),
            ("inference", vec![chat(QWEN_LOCAL, QWEN_SLUG)]),
        ] {
            orch.seed_model_catalog_for_test(ProviderModelCatalog {
                backend: backend.to_string(),
                models,
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            });
        }
    }

    async fn orchestrator() -> Orchestrator {
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        seed_edit_catalog(&orch).await;
        orch
    }

    fn pinned(backend: &str, model: &str) -> Result<ModelSelection, String> {
        Ok(ModelSelection::new(backend, Model::new(model)))
    }

    #[tokio::test]
    async fn a_model_edit_stores_the_offer_as_the_catalog_spells_it() {
        let orch = orchestrator().await;
        let resolve = |provider: Option<&str>, requested: &str| {
            resolve_model_edit(&orch, None, provider, requested)
        };

        assert_eq!(resolve(Some("claude"), "Opus"), pinned("claude", "opus"));
        assert_eq!(resolve(None, "Opus"), pinned("claude", "opus"));
        assert_eq!(
            resolve(Some("claude"), "openrouter/qwen/qwen3.6-35b-a3b"),
            pinned("openrouter", QWEN_SLUG)
        );
        assert_eq!(resolve(None, QWEN_LOCAL), pinned("inference", QWEN_LOCAL));
        assert_eq!(
            resolve(Some("inference"), QWEN_LOCAL),
            pinned("inference", QWEN_LOCAL)
        );
    }

    #[tokio::test]
    async fn a_model_edit_refuses_what_it_cannot_pin() {
        let orch = orchestrator().await;
        let resolve = |provider: Option<&str>, requested: &str| {
            resolve_model_edit(&orch, None, provider, requested).unwrap_err()
        };

        resolve(Some("claude"), "opus-9");
        resolve(None, QWEN_SLUG);
    }
}
