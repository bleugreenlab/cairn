//! The one way inference changes reach the model catalog.
//!
//! What the `inference` provider offers is read from the deployments in the
//! inventory whose profiles are not unpromoted generated drafts
//! (`inference_route::served_now`). So anything that changes that set (a
//! verification pass promoting a draft, a generation ending, a profile or
//! deployment written or removed, a run writing an ordinary deployment) calls
//! [`invalidate`], never the provider refresh directly.
//!
//! Invalidations coalesce: one refresher per orchestrator rediscovers the
//! provider, and an invalidation that arrives while it runs makes it run once
//! more rather than starting a second. Refreshes are therefore serial, so an
//! older snapshot can never land after a newer one. Each refresh announces
//! the catalog moved (`config-changed` for `model_catalog`) when it lands.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{LazyLock, Mutex};

use super::Orchestrator;
use crate::backends::inference::INFERENCE_BACKEND_KEY;

/// Per orchestrator (keyed by its config directory): whether a refresher is
/// running, and how many invalidations have been asked for.
static REFRESHERS: LazyLock<Mutex<HashMap<PathBuf, (bool, u64)>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Ask for the inference provider's catalog to be rediscovered.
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
    // Discovery builds blocking HTTP clients, which may not be dropped on a
    // runtime thread, so it runs on a thread of its own.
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

/// Rediscover the inference provider now, on the calling thread (never a
/// runtime thread), and announce it.
pub(crate) fn refresh_now(orch: &Orchestrator) {
    orch.refresh_provider_model_catalog_blocking(INFERENCE_BACKEND_KEY);
    let _ = orch.services.emitter.emit(
        "config-changed",
        serde_json::json!({"entity_type": "model_catalog"}),
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use cairn_db::turso::params;
    use cairn_inference::InferenceProfileId;

    use super::*;
    use crate::orchestrator::inference::{load_inventory, write_inventory, Authoring, Removals};
    use crate::orchestrator::inference_generate::promotion::surface_of;
    use crate::orchestrator::inference_verify::digest;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    const RECORDS: &str = r#"
models:
  - {name: org/Fresh-Model}
profiles:
  - id: fresh
    model:
      name: org/Fresh-Model
      weights: [{repo: org/Fresh-Model-GGUF, revision: abc, path: m.gguf, sha256: SHA}]
    servedName: org/Fresh-Model
    engine: {kind: container, image: "ghcr.io/ggml-org/llama.cpp@sha256:SHA", server: llamaCpp, args: [-m, "{weights}"]}
    requirements: {machines: 1}
deployments:
  - {id: fresh-box, profile: fresh, machines: [box], head: box, apiPort: 8080, apiPath: /v1, healthPath: /health}
machines:
  - {name: box, address: 10.0.0.9}
"#;

    /// The inference provider's catalog after a refresh, as model ids.
    async fn offered(orch: &Orchestrator) -> Vec<String> {
        let refresher = orch.clone();
        tokio::task::spawn_blocking(move || refresh_now(&refresher))
            .await
            .unwrap();
        orch.model_catalog
            .read()
            .unwrap()
            .get(INFERENCE_BACKEND_KEY)
            .map(|entry| entry.models.iter().map(|model| model.id.clone()).collect())
            .unwrap_or_default()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_promoted_draft_appears_without_restart_and_a_removed_one_goes() {
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            Arc::new(cairn_core_base::storage::migrated_test_db("inference-catalog-refresh").await),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        let db = &orch.db.local;
        write_inventory(db, &Authoring::Replace(RECORDS.replace("SHA", SHA)))
            .await
            .unwrap();
        let profile =
            load_inventory(db).await.unwrap().profiles[&InferenceProfileId::from("fresh")].clone();
        // A generation's draft: its ownership row governs it, and nothing has
        // promoted it yet.
        db.execute(
            "INSERT INTO inference_generated_profiles
               (profile_id, generation_id, revision, profile_digest, surface_digest, active)
             VALUES ('fresh', 'g', 1, ?1, ?2, 1)",
            params![digest(&profile), surface_of(&profile)],
        )
        .await
        .unwrap();
        assert!(
            !offered(&orch)
                .await
                .contains(&"org/Fresh-Model".to_string()),
            "an unpromoted draft's deployment is never offered"
        );

        // Its verification's pass promotes it.
        db.execute(
            "UPDATE inference_generated_profiles SET promoted_verification_id = 'v' WHERE profile_id = 'fresh'",
            (),
        )
        .await
        .unwrap();
        assert!(
            offered(&orch)
                .await
                .contains(&"org/Fresh-Model".to_string()),
            "a promoted draft is offered on the next refresh, with no restart"
        );

        // Its deployment removed: it is no longer served.
        write_inventory(
            db,
            &Authoring::Patch {
                upsert: None,
                remove: Removals {
                    deployments: vec!["fresh-box".into()],
                    ..Removals::default()
                },
            },
        )
        .await
        .unwrap();
        assert!(!offered(&orch)
            .await
            .contains(&"org/Fresh-Model".to_string()));
    }
}
