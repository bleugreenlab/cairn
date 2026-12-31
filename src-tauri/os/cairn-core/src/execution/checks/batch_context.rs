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
    let _ = (orch, job_id);
    BatchCadenceContext::default()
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
