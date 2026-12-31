use crate::execution::batched_merge::{landing_route, LandingRoute};
use crate::orchestrator::Orchestrator;
use cairn_config::project_settings::BatchCadenceContext;

pub(crate) async fn batch_cadence_context(
    orch: &Orchestrator,
    job_id: &str,
) -> BatchCadenceContext {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(context) = testing::context(orch, job_id) {
        return context;
    }
    let route = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
        Ok(db) => landing_route(orch, &db, job_id).await,
        Err(error) => Err(error.to_string()),
    };
    match route {
        Ok(LandingRoute::Direct) => BatchCadenceContext::default(),
        Ok(route) => BatchCadenceContext {
            batched_merge_enabled: true,
            is_batch_issue: route == LandingRoute::Batch,
        },
        Err(error) => {
            log::warn!("batch checks for job {job_id} are kept on its own branch: {error}");
            BatchCadenceContext::default()
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::{LazyLock, Mutex};

    type Contexts = HashMap<(PathBuf, String), BatchCadenceContext>;
    static CONTEXTS: LazyLock<Mutex<Contexts>> = LazyLock::new(Default::default);

    pub fn set_context(orch: &Orchestrator, job_id: &str, context: BatchCadenceContext) {
        CONTEXTS
            .lock()
            .unwrap()
            .insert((orch.config_dir.clone(), job_id.to_string()), context);
    }

    pub(super) fn context(orch: &Orchestrator, job_id: &str) -> Option<BatchCadenceContext> {
        CONTEXTS
            .lock()
            .unwrap()
            .get(&(orch.config_dir.clone(), job_id.to_string()))
            .copied()
    }
}
