use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{LazyLock, Mutex};

use super::Orchestrator;
use crate::backends::inference::INFERENCE_BACKEND_KEY;

static REFRESHERS: LazyLock<Mutex<HashMap<PathBuf, (bool, u64)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub fn invalidate(orch: &Orchestrator) {
    if !orch.catalog_rediscovery {
        return;
    }
    let key = orch.config_dir.clone();
    {
        let mut refreshers = REFRESHERS.lock().unwrap_or_else(|e| e.into_inner());
        let (running, asked) = refreshers.entry(key.clone()).or_insert((false, 0));
        *asked += 1;
        if *running {
            return;
        }
        *running = true;
    }
    let orch = orch.clone();
    // WHY: discovery builds blocking HTTP clients, which may not be dropped on a
    // runtime thread.
    std::thread::spawn(move || loop {
        let seen = asked(&key);
        refresh_now(&orch);
        let mut refreshers = REFRESHERS.lock().unwrap_or_else(|e| e.into_inner());
        let entry = refreshers.entry(key.clone()).or_insert((true, seen));
        if entry.1 == seen {
            entry.0 = false;
            return;
        }
    });
}

fn asked(key: &PathBuf) -> u64 {
    REFRESHERS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(key)
        .map_or(0, |(_, asked)| *asked)
}

#[doc(hidden)]
pub fn refresh_now(orch: &Orchestrator) {
    orch.refresh_provider_model_catalog_blocking(INFERENCE_BACKEND_KEY);
    let _ = orch.services.emitter.emit(
        "config-changed",
        serde_json::json!({"entity_type": "model_catalog"}),
    );
}

pub(crate) async fn observe_placement(orch: &Orchestrator) {
    if !orch.catalog_rediscovery {
        return;
    }
    let snapshot = match crate::backends::inference::availability_snapshot(orch).await {
        Ok(snapshot) => snapshot,
        Err(error) => {
            log::debug!("models: could not observe live inference placement: {error}");
            return;
        }
    };
    {
        let mut previous = orch
            .inference_availability
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *previous == snapshot {
            return;
        }
        *previous = snapshot;
    }
    let _ = orch.services.emitter.emit(
        "config-changed",
        serde_json::json!({"entity_type": "model_catalog"}),
    );
    orch.retry_workspace_embedding_for(INFERENCE_BACKEND_KEY);
}
