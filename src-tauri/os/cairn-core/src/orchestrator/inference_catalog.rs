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

    async fn live_models(
        orch: &Orchestrator,
    ) -> Vec<cairn_models::types::catalog::DiscoveredModel> {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            let mut catalog = orch.model_catalog.read().unwrap()[INFERENCE_BACKEND_KEY].clone();
            crate::backends::inference::live_catalog(&orch, &mut catalog);
            catalog.models
        })
        .await
        .unwrap()
    }

    #[derive(Clone, Copy)]
    enum Readiness {
        FullRefresh,
        InferenceRefresh,
        Placement,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn inference_embeddings_recover_after_discovery_and_placement() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        use cairn_common::executor_protocol::DeploymentPhaseReport;
        use cairn_core_base::services::testing::CapturingEmitter;
        use cairn_fleet::model_room::DeploymentReportReceived;
        use cairn_inference::control::Phase;
        use cairn_models::types::catalog::{ModelAvailability, VerbKind};
        use serde_json::json;

        use crate::embeddings::space::{recorded_space, Trigger};
        use crate::fleet::models::pass_for_orchestrator;
        use crate::models::UpdateSettings;
        use crate::orchestrator::inference_control::on_report;

        for readiness in [
            Readiness::FullRefresh,
            Readiness::InferenceRefresh,
            Readiness::Placement,
        ] {
            let delayed = matches!(readiness, Readiness::Placement);
            let requests = Arc::new(AtomicUsize::new(0));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let app = axum::Router::new()
                .route("/v1/models", axum::routing::get(|| async { "{}" }))
                .route(
                    "/v1/embeddings",
                    axum::routing::post({
                        let requests = requests.clone();
                        move || {
                            let requests = requests.clone();
                            async move {
                                requests.fetch_add(1, Ordering::Relaxed);
                                axum::Json(json!({
                                    "model": "org/Fresh-Model",
                                    "data": [{"index": 0, "embedding": [0.5, 0.5, 0.5, 0.5]}],
                                    "usage": {"prompt_tokens": 1}
                                }))
                            }
                        }
                    }),
                );
            let endpoint =
                cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let root = tempfile::tempdir().unwrap();
            let db = cairn_core_base::storage::migrated_test_db("inference-embedding-retry").await;
            let state = Arc::new(DbState::new(
                Arc::new(db),
                Arc::new(SearchIndex::open_or_create(root.path().join("search.db")).unwrap()),
            ));
            let emitter = Arc::new(CapturingEmitter::new());
            let orch = Orchestrator::builder(
                state,
                Arc::new(
                    TestServicesBuilder::new()
                        .with_emitter(emitter.clone())
                        .build(),
                ),
                root.path().to_owned(),
                crate::surface_testing::surface_ports(),
            )
            .catalog_rediscovery(true)
            .build();
            let db = &orch.db.local;
            let records = RECORDS
                .replace("SHA", SHA)
                .replace("fresh-box", &format!("embed-box-{port}"))
                .replace("apiPort: 8080", &format!("apiPort: {port}"))
                .replace("10.0.0.9", "127.0.0.1")
                .replace("    requirements:", "    verbs: [embed]\n    requirements:");
            let deployment = format!("embed-box-{port}");
            write_inventory(db, &Authoring::Replace(records))
                .await
                .unwrap();

            let healthy = || DeploymentReportReceived {
                executor: "box".into(),
                command_id: "probe-fixture".into(),
                deployment: deployment.clone(),
                phase: DeploymentPhaseReport::Healthy {
                    ran_start: false,
                    timing: None,
                },
            };
            let emit_count = || {
                emitter
                    .events_named("config-changed")
                    .iter()
                    .filter(|event| event["entity_type"] == "model_catalog")
                    .count()
            };
            let now = cairn_fleet::unix_time_ms() as i64;
            let attach = || {
                orch.fleet
                    .seed_host_for_test("box", cairn_fleet::pools::tests::spark(1))
            };
            let mut executor = if delayed {
                None
            } else {
                let executor = attach();
                on_report(db, healthy(), now).await.unwrap();
                Some(executor)
            };
            pass_for_orchestrator(&orch, now).await.unwrap();
            assert_eq!(emit_count(), 0);
            if delayed {
                assert_eq!(offered(&orch).await, ["org/Fresh-Model"]);
                assert!(live_models(&orch).await.is_empty());
            }
            orch.store_settings_unchecked_for_test(UpdateSettings {
                embedding_model: Some(Some("inference/org/Fresh-Model".into())),
                ..Default::default()
            });
            assert!(orch
                .activate_requested_embedding(Trigger::Startup)
                .await
                .is_err());
            assert_eq!(requests.load(Ordering::Relaxed), 0);

            let keeper = orch.space_keeper();
            let resumed = keeper.rest(Duration::from_secs(30));
            tokio::pin!(resumed);
            assert!(futures_util::poll!(&mut resumed).is_pending());
            match readiness {
                Readiness::FullRefresh | Readiness::InferenceRefresh => {
                    let refresher = orch.clone();
                    tokio::task::spawn_blocking(move || match readiness {
                        Readiness::FullRefresh => refresher.refresh_model_catalog(),
                        _ => refresh_now(&refresher),
                    })
                    .await
                    .unwrap();
                    assert_eq!(emit_count(), 1);
                }
                Readiness::Placement => {
                    pass_for_orchestrator(&orch, now + 1).await.unwrap();
                    assert_eq!(emit_count(), 1);
                    db.execute(
                        "INSERT INTO inference_deployment_state
                         (deployment_id, phase_json, command_id, updated_at)
                         VALUES (?1, ?2, NULL, ?3)",
                        params![
                            deployment.as_str(),
                            serde_json::to_string(&Phase::Starting {
                                since_ms: now,
                                requested_ms: now
                            })
                            .unwrap(),
                            now,
                        ],
                    )
                    .await
                    .unwrap();
                    executor = Some(attach());
                    pass_for_orchestrator(&orch, now + 2).await.unwrap();
                    assert_eq!(emit_count(), 2);
                    assert!(matches!(
                        live_models(&orch).await[0].availability_by_verb[&VerbKind::Embed],
                        ModelAvailability::Loading { .. }
                    ));
                    pass_for_orchestrator(&orch, now + 1_000).await.unwrap();
                    assert_eq!(emit_count(), 2);
                    assert_eq!(requests.load(Ordering::Relaxed), 0);
                    on_report(db, healthy(), now + 1_001).await.unwrap();
                    pass_for_orchestrator(&orch, now + 1_001).await.unwrap();
                    assert_eq!(emit_count(), 3);
                    assert!(matches!(
                        live_models(&orch).await[0].availability_by_verb[&VerbKind::Embed],
                        ModelAvailability::Loaded { .. }
                    ));
                }
            }
            tokio::time::timeout(Duration::from_secs(10), resumed)
                .await
                .unwrap();
            let active = orch
                .embedder()
                .space()
                .expect("automatic verified activation");
            assert_eq!(active.provider, INFERENCE_BACKEND_KEY);
            assert_eq!(active.model, "org/Fresh-Model");
            assert_eq!(recorded_space(db).await.unwrap(), Some(active));
            let probes = requests.load(Ordering::Relaxed);
            assert!(probes > 0);
            pass_for_orchestrator(&orch, now + 1_002).await.unwrap();
            pass_for_orchestrator(&orch, now + 1_003).await.unwrap();
            assert_eq!(emit_count(), if delayed { 3 } else { 2 });

            orch.fleet.hydrate_machine_roles([(
                executor.unwrap(),
                crate::fleet::MachineRole::ExplicitOnly,
            )]);
            pass_for_orchestrator(&orch, now + 1_004).await.unwrap();
            assert_eq!(emit_count(), if delayed { 4 } else { 3 });
            assert!(live_models(&orch).await.is_empty());
            assert_eq!(requests.load(Ordering::Relaxed), probes);
            endpoint.abort();
        }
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
