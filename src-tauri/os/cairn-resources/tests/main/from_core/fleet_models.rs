//! Moved from cairn-core `fleet/models/tests.rs`.

use cairn_core::internal::fleet::models::testing::*;

/// The host: one pass against a real store and a fake fleet.
mod host {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Mutex;

    use cairn_common::executor_protocol::{DeploymentOperation, MachineModelResident, MachineRole};
    use cairn_db::turso::params;
    use cairn_inference::control::Phase;

    use super::pool;
    use cairn_core::internal::fleet::models::requests::RequestState;
    use cairn_core::internal::fleet::models::{
        by_hand, deployment_use_with, pass, pin_inner, pin_with, preference_with, release_with,
        request_with, status_with, store, unload_with, view_with, DeploymentUse, Host,
        ModelPlacement, PinTarget,
    };
    use cairn_core::internal::fleet::pools::Pool;
    use cairn_core::internal::orchestrator::inference_control::testing::{
        phase, profile, sparks_db, FakeHeads, DSV4F, QWEN, SP1, SP2,
    };
    use cairn_core::internal::orchestrator::inference_control::Heads;
    use cairn_core::internal::storage::LocalDb;
    use cairn_inference::DeploymentId;

    const GIB: u64 = 1 << 30;
    const SPARKS: &str = "bginf-sp1+bginf-sp2";

    #[derive(Default)]
    struct FakeHost {
        heads: FakeHeads,
        models: ModelPlacement,
        pools: Vec<Pool>,
        published: Mutex<HashMap<String, Vec<MachineModelResident>>>,
    }

    impl Host for FakeHost {
        fn heads(&self) -> &dyn Heads {
            &self.heads
        }
        fn models(&self) -> &ModelPlacement {
            &self.models
        }
        fn pools(&self) -> Vec<Pool> {
            self.pools.clone()
        }
        fn roles(&self) -> BTreeMap<String, MachineRole> {
            BTreeMap::new()
        }
        fn publish(&self, by_machine: HashMap<String, Vec<MachineModelResident>>) {
            *self.published.lock().unwrap() = by_machine;
        }
    }

    fn sparks() -> FakeHost {
        FakeHost {
            pools: vec![pool(&[SP1, SP2])],
            ..FakeHost::default()
        }
    }

    async fn footprint(db: &LocalDb, gib: u64) {
        db.execute(
            "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json)
             VALUES (?1, ?1, 0, 1, 'healthy', 240000, ?2)",
            params![DSV4F, format!("{{\"{SP1}\":{},\"{SP2}\":{}}}", gib * GIB, gib * GIB)],
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_availability_comes_from_stored_deployments_and_a_real_placement_pass() {
        use std::sync::Arc;

        use cairn_common::query::parse_query_params;
        use cairn_models::interface::{ModelScope, Models};
        use cairn_models::types::catalog::{ModelAvailability, ProviderModelCatalog, VerbKind};

        use cairn_core::internal::db::DbState;
        use cairn_core::internal::orchestrator::inference::load_inventory;
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core::internal::services::testing::TestServicesBuilder;
        use cairn_core::internal::storage::SearchIndex;

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap();
        let config_dir = root.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let db = Arc::new(sparks_db("models-host-catalog").await);
        db.execute(
            "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, timing_json)
             VALUES (?1, ?1, 0, 524000, 'healthy', 524000, ?2)",
            params![
                DSV4F,
                serde_json::to_string(
                    &cairn_core::internal::orchestrator::inference_control::testing::split_timing()
                )
                .unwrap()
            ],
        )
        .await
        .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap());
        let orch = OrchestratorBuilder::new(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            std::sync::Arc::new(cairn_resources::ResourcesHost),
        )
        .build();
        let inventory = load_inventory(&db).await.unwrap();
        let cached = ProviderModelCatalog {
            backend: "inference".into(),
            models: cairn_inference::served::served_models(&inventory, &BTreeMap::new())
                .iter()
                .map(cairn_core::internal::backends::inference::discovered)
                .collect(),
            options: vec![],
            refreshed_at: Some(42),
            error: None,
        };
        assert_eq!(cached.models.len(), 2);
        orch.seed_model_catalog_for_test(cached.clone());

        let mut host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        let render = |query: &str| {
            cairn_resources::testing::models::render_catalog(
                &orch,
                &parse_query_params(query).unwrap(),
            )
            .unwrap()
        };
        let read = || {
            Models::catalog(&orch, &ModelScope::workspace())
                .unwrap()
                .providers
                .into_iter()
                .find(|provider| provider.descriptor.key == "inference")
                .unwrap()
                .models
                .unwrap()
                .models
        };
        let now = cairn_core::internal::fleet::unix_time_ms() as i64;
        let requested = now - 75_000;
        for (phase, label) in [
            (Phase::Stopped { since_ms: now }, "loadable"),
            (
                Phase::Healthy {
                    since_ms: now,
                    load_ms: Some(1_211_000),
                },
                "loaded",
            ),
            (
                Phase::Starting {
                    since_ms: now - 5_000,
                    requested_ms: requested,
                },
                "loading",
            ),
        ] {
            db.execute(
                "INSERT OR REPLACE INTO inference_deployment_state
                   (deployment_id, phase_json, command_id, updated_at)
                 VALUES (?1, ?2, NULL, ?3)",
                params![DSV4F, serde_json::to_string(&phase).unwrap(), now],
            )
            .await
            .unwrap();
            pass(&db, &host, now).await.unwrap();
            let view = cairn_core::internal::fleet::models::view_with(&db, &host)
                .await
                .unwrap();
            assert_eq!(
                view.routes[DSV4F][&VerbKind::Complete],
                DeploymentId::from(DSV4F)
            );
            // Only the fleet boundary is fake: the pass built this book from
            // stored inventory, phase, load history and lease records.
            *orch.fleet.models.book.lock().await = host.models.book.lock().await.clone();

            let before = cairn_core::internal::fleet::unix_time_ms() as i64;
            let models = read();
            let model = models.iter().find(|model| model.model == DSV4F).unwrap();
            let availability = model.availability.as_ref().unwrap();
            let after = cairn_core::internal::fleet::unix_time_ms() as i64;
            match (label, availability) {
                (
                    "loadable",
                    ModelAvailability::Loadable {
                        pool,
                        expected_load_ms,
                    },
                ) => {
                    assert_eq!(pool, SPARKS);
                    assert_eq!(
                        *expected_load_ms,
                        Some(5_000),
                        "the engine's load, not the 8m 44s startup"
                    );
                }
                ("loaded", ModelAvailability::Loaded { pool }) => assert_eq!(pool, SPARKS),
                (
                    "loading",
                    ModelAvailability::Loading {
                        pool,
                        expected_load_ms,
                        elapsed_ms,
                    },
                ) => {
                    assert_eq!(pool, SPARKS);
                    assert_eq!(
                        *expected_load_ms,
                        Some(5_000),
                        "the engine's load, not the 8m 44s startup"
                    );
                    assert!((before - requested) as u64 <= *elapsed_ms);
                    assert!(*elapsed_ms <= (after - requested) as u64);
                }
                _ => panic!("expected {label}, got {availability:?}"),
            }
            for verb in [VerbKind::Complete, VerbKind::Session, VerbKind::Decide] {
                assert_eq!(model.availability_by_verb.get(&verb), Some(availability));
            }

            let markdown = render("provider=inference&serves=complete");
            markdown.lines().find(|line| line.contains(DSV4F)).unwrap();
            let json: serde_json::Value =
                serde_json::from_str(&render("provider=inference&serves=complete&format=json"))
                    .unwrap();
            let encoded = json["providers"][0]["catalog"]["models"]
                .as_array()
                .unwrap()
                .iter()
                .find(|model| model["model"] == DSV4F)
                .unwrap();
            assert_eq!(encoded["availability"]["pool"], SPARKS);
            assert_eq!(encoded["availability"]["state"], label);
            assert_eq!(
                encoded["availabilityByVerb"]["complete"],
                encoded["availability"]
            );
            if label != "loaded" {
                assert_eq!(encoded["availability"]["expectedLoadMs"], 5_000);
            }
            if label == "loading" {
                let elapsed = encoded["availability"]["elapsedMs"].as_u64().unwrap();
                assert!((before - requested) as u64 <= elapsed);
                assert!(
                    elapsed
                        <= (cairn_core::internal::fleet::unix_time_ms() as i64 - requested) as u64
                );
            }
            assert_eq!(orch.cached_model_catalog_for_test("inference"), cached);
        }

        host.pools.clear();
        pass(&db, &host, now).await.unwrap();
        *orch.fleet.models.book.lock().await = host.models.book.lock().await.clone();
        assert!(
            read().is_empty(),
            "stored deployments without a pool are not offered"
        );
        let markdown = render("provider=inference");
        assert!(!markdown.contains(&format!("`{DSV4F}`")));
        assert!(!markdown.contains(&format!("`{QWEN}`")));
        let json = render("provider=inference&format=json");
        assert!(!json.contains(DSV4F) && !json.contains(QWEN), "{json}");
        assert_eq!(orch.cached_model_catalog_for_test("inference"), cached);
        assert!(
            host.heads.starts().is_empty(),
            "catalog reads never launch an engine"
        );
    }

    /// A profile a generation names as its draft is governed by the promotion
    /// gate: until a pass of exactly what it is now promotes it, placement's
    /// catalog refuses it, so no warm model, model pin or deployment pin
    /// outside the operator-approved verification claim acquires it.
    #[tokio::test]
    async fn an_unpromoted_generated_profile_is_not_acquired_until_a_pass_promotes_it() {
        use cairn_core::internal::orchestrator::inference::load_inventory;
        use cairn_core::internal::orchestrator::inference_verify::digest;
        let db = sparks_db("models-unpromoted-generated").await;
        db.execute("INSERT INTO inference_generations
            (id,project_id,job_id,node_uri,model,pool,state,draft_profile,draft_written_at,started_at)
            VALUES ('g','p','j','cairn://p/p/1/1/g',?1,?2,'failed',?1,1,1)",
            (DSV4F, SPARKS)).await.unwrap();
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        // A preference written before the generation is re-evaluated on every pass.
        store::save_preference(
            &db,
            &SPARKS.into(),
            &cairn_core::internal::fleet::models::Preference {
                warm_model: Some(DSV4F.into()),
                idle_override_secs: Some(0),
            },
            1,
        )
        .await
        .unwrap();
        pass(&db, &host, 1_000).await.unwrap();
        pass(&db, &host, 2_000).await.unwrap();
        assert!(
            host.heads.starts().is_empty(),
            "warming must not acquire it"
        );
        let model_pin = PinTarget::Model {
            name: DSV4F.into(),
            pool: None,
        };
        assert!(pin_with(&db, &host, model_pin.clone(), "operator", 2_001)
            .await
            .is_err());
        assert!(
            pin_with(
                &db,
                &host,
                PinTarget::Deployment(DSV4F.into()),
                "verify:v",
                2_002
            )
            .await
            .is_err(),
            "only the claim the operator approved may start an unpromoted draft"
        );
        assert!(host.models.book.lock().await.state.residents.is_empty());

        let inventory = load_inventory(&db).await.unwrap();
        let current = digest(&inventory.profiles[&DSV4F.into()]);
        db.execute("INSERT INTO inference_verifications
            (id,profile_id,profile_digest,pool_id,deployment_id,machines_json,requested_by,started_at,outcome,stage)
            VALUES ('v',?1,?2,?3,?1,'[]','operator',3,'passed','done')",
            (DSV4F, current.as_str(), SPARKS)).await.unwrap();
        pin_with(&db, &host, model_pin, "operator", 3_000)
            .await
            .unwrap();
        assert!(
            !host.models.book.lock().await.state.residents.is_empty(),
            "a pass of what it is now promotes it"
        );
    }

    #[tokio::test]
    async fn exact_profile_request_records_only_the_selected_deployment() {
        use cairn_core::internal::orchestrator::inference::{
            load_inventory, write_inventory, Authoring, Removals,
        };
        let db = sparks_db("models-exact-profile").await;
        let mut inventory = load_inventory(&db).await.unwrap();
        let mut selected = inventory.profiles[&DSV4F.into()].clone();
        selected.id = "selected".into();
        inventory.insert_profile(selected);
        let mut deployed = inventory.deployments[&DSV4F.into()].clone();
        deployed.id = "z-selected".into();
        deployed.profile = "selected".into();
        deployed.api_port = 9998;
        inventory.insert_deployment(deployed);
        write_inventory(
            &db,
            &Authoring::Patch {
                upsert: Some(inventory.to_yaml()),
                remove: Removals::default(),
            },
        )
        .await
        .unwrap();
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        let handle = cairn_core::internal::fleet::models::request_selection_with(
            &db,
            &host,
            (DSV4F, Some("selected"), None),
            None,
            "operator",
            Some(&SPARKS.into()),
            1_000,
        )
        .await
        .unwrap();
        assert_eq!(handle.deployment.as_str(), "z-selected");
        let requests = store::load_every_request(&db).await.unwrap();
        assert!(requests
            .iter()
            .all(|request| request.deployment.as_str() == "z-selected"));
        assert!(cairn_core::internal::fleet::models::request_selection_with(
            &db,
            &host,
            (DSV4F, Some("missing"), None),
            None,
            "operator",
            Some(&SPARKS.into()),
            1_001
        )
        .await
        .is_err());
        assert_eq!(
            store::load_every_request(&db).await.unwrap().len(),
            requests.len()
        );
    }

    /// A request acquires the gang in one decision: both Sparks carry the
    /// reservation from the same pass. The start waits while the work on sp1
    /// may finish, then only the check in the way is preempted (never the
    /// agent turn), and the start goes once the room is back.
    #[tokio::test]
    async fn a_request_reserves_the_gang_drains_it_and_launches_once_it_fits() {
        let db = sparks_db("models-host-drain").await;
        footprint(&db, 100).await;
        let host = sparks();
        host.heads.attach(SP1, 60, 0);
        host.heads.attach(SP2, 110, 0);
        host.heads.run(SP1, "check-big", true, 45);
        host.heads.run(SP1, "check-small", true, 5);
        host.heads.run(SP1, "turn", false, 30);

        let handle = request_with(&db, &host, DSV4F, None, "agent-1", None, 1_000)
            .await
            .unwrap();
        assert_eq!(handle.pool.as_str(), SPARKS);
        assert_eq!(phase(&db, DSV4F).await.label(), "reserving");
        let published = host.published.lock().unwrap().clone();
        for machine in [SP1, SP2] {
            let resident = &published[machine][0];
            assert_eq!(resident.deployment, DSV4F);
            assert_eq!(resident.phase, "reserving");
            assert_eq!(resident.held_bytes, Some(100 * GIB));
            assert!(resident.unified && resident.leased && !resident.pinned);
        }
        pass(&db, &host, 2_000).await.unwrap();
        status_with(&db, &host, handle.id).await.unwrap();
        assert!(host.heads.starts().is_empty());

        let past =
            1_000 + (cairn_core::internal::fleet::models::room::DRAIN_BOUND_SECS as i64) * 1_000;
        pass(&db, &host, past).await.unwrap();
        let preempted = host.heads.preempted.lock().unwrap().clone();
        assert_eq!(
            preempted
                .iter()
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>(),
            ["check-big"]
        );
        assert_eq!(
            (preempted[0].1.need_bytes, preempted[0].1.free_bytes),
            (100 * GIB, 60 * GIB)
        );
        assert!(
            host.heads.starts().is_empty(),
            "the memory is on its way back"
        );

        host.heads
            .running
            .lock()
            .unwrap()
            .get_mut(SP1)
            .unwrap()
            .retain(|b| !b.preempted);
        host.heads.attach(SP1, 105, 0);
        pass(&db, &host, past + 5_000).await.unwrap();
        assert_eq!(host.heads.starts(), [DSV4F]);
        let (executor, ..) = host.heads.last_sent();
        assert_eq!(executor, SP1, "only the head acts");
        assert_eq!(phase(&db, DSV4F).await.label(), "starting");
    }

    async fn settled_footprint(db: &LocalDb, deployment: &str, machines: &[&str], gib: u64) {
        let footprint: BTreeMap<&str, u64> = machines.iter().map(|m| (*m, gib * GIB)).collect();
        db.execute(
            "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json)
             VALUES (?1, ?1, 0, 1, 'healthy', 240000, ?2)",
            params![deployment, serde_json::to_string(&footprint).unwrap()],
        )
        .await
        .unwrap();
    }

    /// dsv4f-tp2 (60 GiB a Spark) and qwen36-fast (40 GiB on sp1), each
    /// started by hand, on Sparks whose models may take `usable` GiB and
    /// which read 95 GiB free.
    async fn side_by_side(name: &str, usable: u64) -> (LocalDb, FakeHost) {
        let db = sparks_db(name).await;
        settled_footprint(&db, DSV4F, &[SP1, SP2], 60).await;
        settled_footprint(&db, QWEN, &[SP1], 40).await;
        let host = sparks();
        for machine in [SP1, SP2] {
            host.heads.attach(machine, 95, 0);
            host.heads.usable(machine, usable);
        }
        by_hand(&db, &host, DSV4F, "operator", true, 1_000)
            .await
            .unwrap();
        assert_eq!(host.heads.starts(), [DSV4F]);
        (db, host)
    }

    /// Two models that fit in sp1's memory together are both resident there.
    /// The second's start waits for the room the first, still loading, has
    /// yet to take from what sp1 reads free, and goes once the first is in.
    #[tokio::test]
    async fn two_models_that_fit_together_run_on_one_machine() {
        let (db, host) = side_by_side("models-host-side-by-side", 110).await;
        let said = by_hand(&db, &host, QWEN, "operator", true, 2_000)
            .await
            .unwrap();
        assert!(said.contains("started by operator"), "{said}");
        let residents: Vec<String> = host
            .models
            .book
            .lock()
            .await
            .state
            .residents
            .keys()
            .map(ToString::to_string)
            .collect();
        assert_eq!(residents, [DSV4F, QWEN]);
        assert_eq!(
            host.heads.starts(),
            [DSV4F],
            "95 GiB free, 60 of it still to go to the loading dsv4f-tp2"
        );
        assert_eq!(phase(&db, QWEN).await.label(), "reserving");

        let healthy = Phase::Healthy {
            since_ms: 2_500,
            load_ms: None,
        };
        db.execute(
            "INSERT OR REPLACE INTO inference_deployment_state
               (deployment_id, phase_json, command_id, updated_at)
             VALUES (?1, ?2, NULL, 2500)",
            params![DSV4F, serde_json::to_string(&healthy).unwrap()],
        )
        .await
        .unwrap();
        host.heads.attach(SP1, 45, 0);
        host.heads.usable(SP1, 110);
        pass(&db, &host, 3_000).await.unwrap();
        assert_eq!(host.heads.starts(), [DSV4F, QWEN]);
        assert_eq!(phase(&db, DSV4F).await, healthy, "left as it is");
    }

    #[tokio::test]
    async fn a_start_by_hand_that_does_not_fit_beside_the_residents_is_refused_naming_why() {
        let (db, host) = side_by_side("models-host-no-room", 90).await;
        let refused = by_hand(&db, &host, QWEN, "operator", true, 2_000)
            .await
            .unwrap_err();
        assert!(
            refused.starts_with("Cairn cannot start qwen36-fast: it does not fit beside dsv4f-tp2 (deployment dsv4f-tp2), resident on its machines: on bginf-sp1 qwen36-fast needs 40.0 GiB beside dsv4f-tp2 holding 60.0 GiB, more than the 90.0 GiB models may take there"),
            "{refused}"
        );
        assert_eq!(
            host.models.book.lock().await.state.residents.len(),
            1,
            "nothing displaced"
        );
    }

    /// The operator's pin revokes another holder's pin in its way rather than
    /// being refused, and unloading takes a model down whoever pinned it and
    /// whatever waits for it.
    #[tokio::test]
    async fn the_operator_outranks_another_pin_and_unload_takes_a_model_down() {
        let db = sparks_db("models-host-operator").await;
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        pin_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "verify:dsv4f-tp2",
            1_000,
        )
        .await
        .unwrap();
        pin_inner(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "operator",
            true,
            2_000,
        )
        .await
        .unwrap();
        let pins = store::load_pins(&db).await.unwrap();
        assert_eq!(pins[&DeploymentId::from(DSV4F)].pin.holder, "operator");

        let request =
            store::insert_request(&db, &SPARKS.into(), &DSV4F.into(), DSV4F, "agent", 3_000)
                .await
                .unwrap();
        unload_with(&db, &host, &DSV4F.into(), "operator", 4_000)
            .await
            .unwrap();
        assert!(store::load_pins(&db).await.unwrap().is_empty());
        let requests = store::load_every_request(&db).await.unwrap();
        let request = requests.iter().find(|r| r.id == request).unwrap();
        assert!(
            matches!(request.state, RequestState::Cancelled { .. }),
            "{request:?}"
        );
        assert!(host.models.book.lock().await.state.residents.is_empty());
    }

    /// A pinned model whose load failed stands, and starting it by hand
    /// starts it again rather than answering that it is already resident.
    #[tokio::test]
    async fn start_by_hand_starts_a_failed_pinned_resident_again() {
        let db = sparks_db("models-host-restart").await;
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        pin_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "operator",
            1_000,
        )
        .await
        .unwrap();
        let failed = Phase::Failed {
            at_ms: 2_000,
            reason: "the start command exited 1".into(),
            was_healthy: false,
            cause: cairn_inference::control::FailureCause::Profile,
        };
        db.execute(
            "INSERT OR REPLACE INTO inference_deployment_state
               (deployment_id, phase_json, command_id, updated_at)
             VALUES (?1, ?2, NULL, 2000)",
            params![DSV4F, serde_json::to_string(&failed).unwrap()],
        )
        .await
        .unwrap();
        pass(&db, &host, 3_000).await.unwrap();
        assert_eq!(phase(&db, DSV4F).await, failed, "a failed load stands");

        let said = by_hand(&db, &host, DSV4F, "operator", true, 4_000)
            .await
            .unwrap();
        assert!(said.contains("started again by operator"), "{said}");
        assert_eq!(phase(&db, DSV4F).await.label(), "starting");
        let view = view_with(&db, &host).await.unwrap();
        let restart = view
            .resident(&DSV4F.into())
            .and_then(|resident| resident.restarted.clone())
            .expect("the deployment page shows the restart");
        assert_eq!(restart.by.as_deref(), Some("operator"));
        assert_eq!(restart.failed_at, 2_000);
    }

    /// A pin acquires its model at once and displaces what is idle there;
    /// another holder's pin on the same machines is refused by name, the same
    /// holder may move its pin, only the holder releases it (anyone may
    /// revoke), and released residency counts from the pin.
    #[tokio::test]
    async fn pins_are_standing_leases_held_by_one_holder() {
        let db = sparks_db("models-host-pins").await;
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);

        pin_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "operator",
            1_000,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, DSV4F).await.label(),
            "starting",
            "acquired, and launched at once: nothing on the gang is in the way"
        );
        assert!(host.published.lock().unwrap()[SP1][0].pinned);

        pin_with(
            &db,
            &host,
            PinTarget::Model {
                name: QWEN.into(),
                pool: None,
            },
            "verify:qwen36-fast",
            2_000,
        )
        .await
        .unwrap_err();
        release_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "someone",
            false,
            3_000,
        )
        .await
        .unwrap_err();

        // The same holder moves its pin to qwen36-fast, which displaces the
        // unpinned dsv4f-tp2 on sp1.
        pin_with(
            &db,
            &host,
            PinTarget::Model {
                name: QWEN.into(),
                pool: None,
            },
            "operator",
            4_000,
        )
        .await
        .unwrap();
        let book = host.models.book.lock().await;
        assert_eq!(
            book.state
                .residents
                .keys()
                .map(|id| id.as_str())
                .collect::<Vec<_>>(),
            [QWEN]
        );
        drop(book);

        // Healthy, then revoked by someone else: it stays, residency from
        // the pin.
        db.execute(
            "INSERT INTO inference_deployment_state (deployment_id, phase_json, command_id, updated_at)
             VALUES (?1, ?2, NULL, 90000)
             ON CONFLICT(deployment_id) DO UPDATE SET phase_json = excluded.phase_json",
            params![QWEN, r#"{"phase":"healthy","since_ms":90000}"#],
        )
        .await
        .unwrap();
        pass(&db, &host, 100_000).await.unwrap();
        release_with(
            &db,
            &host,
            PinTarget::Pool(SPARKS.into()),
            "someone",
            true,
            200_000,
        )
        .await
        .unwrap();
        let book = host.models.book.lock().await;
        let resident = &book.state.residents[&cairn_inference::DeploymentId::from(QWEN)];
        assert_eq!(resident.healthy_since, Some(4_000));
        assert!(!host.published.lock().unwrap()[SP1][0].pinned);
    }

    /// A running verification's pin is ended only by cancelling the
    /// verification: a stop, a release, a revocation and another holder's pin
    /// are each refused naming the verification and its cancel action, never
    /// advising a release or revocation that cannot free the pool.
    #[tokio::test]
    async fn a_verification_s_pin_is_refused_naming_its_cancel_action() {
        let db = sparks_db("models-host-verification-pin").await;
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        pin_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "verify:v1",
            1_000,
        )
        .await
        .unwrap();
        let cancel = r#"write({changes:[{target:"cairn://inference/verifications/v1",mode:"patch",payload:{action:"cancel"}}]})"#;

        let stop = by_hand(&db, &host, DSV4F, "operator", false, 2_000)
            .await
            .unwrap_err();
        assert!(
            stop.starts_with(&format!(
                "Cairn did not stop {DSV4F}: {DSV4F} is held by verification v1 while it runs"
            )),
            "{stop}"
        );
        assert!(stop.ends_with(cancel), "{stop}");
        assert!(!stop.contains("release or revoke the pin first"), "{stop}");

        for (target, revoke) in [
            (
                PinTarget::Model {
                    name: DSV4F.into(),
                    pool: Some(SPARKS.into()),
                },
                true,
            ),
            (PinTarget::Pool(SPARKS.into()), true),
            (PinTarget::Deployment(DSV4F.into()), false),
        ] {
            let refused = release_with(&db, &host, target.clone(), "operator", revoke, 3_000)
                .await
                .unwrap_err();
            assert!(refused.ends_with(cancel), "{target:?}: {refused}");
        }
        let pinned = pin_with(
            &db,
            &host,
            PinTarget::Model {
                name: QWEN.into(),
                pool: None,
            },
            "operator",
            4_000,
        )
        .await
        .unwrap_err();
        assert!(pinned.ends_with(cancel), "{pinned}");
        assert_eq!(
            store::load_pins(&db).await.unwrap()[&DeploymentId::from(DSV4F)]
                .pin
                .holder,
            "verify:v1",
            "nothing took it"
        );
        // The verification releases its own pin.
        release_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "verify:v1",
            false,
            5_000,
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_pool_s_warm_model_must_run_there_and_the_idle_window_reports_its_origin() {
        let db = sparks_db("models-host-preferences").await;
        footprint(&db, 100).await;
        let host = sparks();
        preference_with(
            &db,
            &host,
            &SPARKS.into(),
            Some(Some("Qwen/Qwen3-Embedding-4B".into())),
            None,
            1_000,
        )
        .await
        .unwrap_err();
        preference_with(
            &db,
            &host,
            &SPARKS.into(),
            Some(Some("DSV4F-TP2".into())),
            Some(None),
            1_000,
        )
        .await
        .unwrap();
        assert!(
            preference_with(&db, &host, &"nope".into(), None, Some(Some(60)), 1_000)
                .await
                .unwrap_err()
                .starts_with("there is no pool nope")
        );
        let stored = cairn_core::internal::fleet::models::store::load_preferences(&db)
            .await
            .unwrap();
        assert_eq!(
            stored[&cairn_core::internal::fleet::pools::PoolKey::from(SPARKS)]
                .warm_model
                .as_deref(),
            Some("dsv4f-tp2")
        );
    }

    /// A model left running is adopted on the first pass, a request for it is
    /// ready at once, and nothing is started or stopped for it. It reads as
    /// loaded, and each answered request moves its last use, which is what the
    /// served API's `/v1/models` reports: a served-API request is one of these
    /// requests (`inference_route::ask`).
    #[tokio::test]
    async fn a_running_model_is_adopted_and_answers_at_once() {
        let db = sparks_db("models-host-adopt").await;
        let host = sparks();
        host.heads.attach(SP1, 20, 100);
        db.execute(
            "INSERT INTO inference_deployment_state (deployment_id, phase_json, command_id, updated_at)
             VALUES (?1, ?2, NULL, 1)",
            params![DSV4F, r#"{"phase":"healthy","since_ms":1}"#],
        )
        .await
        .unwrap();
        let handle = request_with(&db, &host, DSV4F, None, "agent-1", None, 1_000)
            .await
            .unwrap();
        let status = status_with(&db, &host, handle.id).await.unwrap();
        assert_eq!(status.request.state, RequestState::Ready { at: 1_000 });
        assert!(host
            .heads
            .sent
            .lock()
            .unwrap()
            .iter()
            .all(|(_, _, _, op)| matches!(op, DeploymentOperation::Probe { .. })));
        assert!(matches!(phase(&db, DSV4F).await, Phase::Healthy { .. }));
        let used = |at| DeploymentUse {
            loaded: true,
            last_used_at: Some(at),
        };
        let uses = deployment_use_with(&db, &host).await.unwrap();
        assert_eq!(uses[&DeploymentId::from(DSV4F)], used(1_000));
        request_with(&db, &host, DSV4F, None, "agent-2", None, 5_000)
            .await
            .unwrap();
        let uses = deployment_use_with(&db, &host).await.unwrap();
        assert_eq!(uses[&DeploymentId::from(DSV4F)], used(5_000));

        // A week of another deployment's answered calls: its last use is its
        // newest answer, and the view carries only the newest of them.
        let week: Vec<String> = (0..2_000)
            .map(|i| format!("('{SPARKS}', 'other', 'm', 'a decision', {i}, 'ready', {i})"))
            .collect();
        db.execute(
            format!(
                "INSERT INTO inference_requests
                   (pool, deployment, model, requester, created_at, state, state_at)
                 VALUES {}",
                week.join(", ")
            ),
            (),
        )
        .await
        .unwrap();
        let uses = deployment_use_with(&db, &host).await.unwrap();
        assert_eq!(uses[&DeploymentId::from(DSV4F)], used(5_000));
        assert_eq!(uses[&DeploymentId::from("other")].last_used_at, Some(1_999));
        let view = view_with(&db, &host).await.unwrap();
        assert_eq!(
            view.requests.len(),
            cairn_core::internal::fleet::models::ANSWERED_SHOWN
        );
        assert_eq!(view.requests.last().unwrap().request.at, 1_999);
        let status = status_with(&db, &host, handle.id).await.unwrap();
        assert_eq!(status.request.state, RequestState::Ready { at: 1_000 });
    }

    /// The fixture's profiles state no memory and only their description
    /// names vLLM's pre-0.34 image, as the bginf-era ones do: the need is that
    /// release's default share, 0.90 of each Spark's 122 GiB, and a request drains only the checks
    /// covering it, never waiting for the Sparks to run nothing.
    #[tokio::test]
    async fn a_predicted_need_drains_only_the_checks_covering_it() {
        let db = sparks_db("models-host-predicted").await;
        let host = sparks();
        host.heads.attach(SP1, 60, 0);
        host.heads.attach(SP2, 115, 0);
        host.heads.run(SP1, "check-big", true, 45);
        host.heads.run(SP1, "check-small", true, 5);
        host.heads.run(SP1, "check-tiny", true, 1);
        host.heads.run(SP1, "turn", false, 2);
        host.heads.run(SP2, "check-beside", true, 4);

        let handle = request_with(&db, &host, DSV4F, None, "agent-1", None, 1_000)
            .await
            .unwrap();
        let predicted = (122.0 * 0.9 * GIB as f64) as u64;
        let published = host.published.lock().unwrap().clone();
        for machine in [SP1, SP2] {
            assert_eq!(published[machine][0].held_bytes, Some(predicted));
        }
        pass(&db, &host, 2_000).await.unwrap();
        status_with(&db, &host, handle.id).await.unwrap();

        let past =
            1_000 + (cairn_core::internal::fleet::models::room::DRAIN_BOUND_SECS as i64) * 1_000;
        pass(&db, &host, past).await.unwrap();
        let mut preempted: Vec<String> = host
            .heads
            .preempted
            .lock()
            .unwrap()
            .iter()
            .map(|(id, _)| id.clone())
            .collect();
        preempted.sort();
        assert_eq!(
            preempted,
            ["check-big", "check-small"],
            "49.8 GiB short on sp1: the two largest checks cover it; the tiny one, the turn and sp2's check run on"
        );
        host.heads
            .running
            .lock()
            .unwrap()
            .get_mut(SP1)
            .unwrap()
            .retain(|b| !b.preempted);
        host.heads.attach(SP1, 110, 0);
        pass(&db, &host, past + 5_000).await.unwrap();
        assert_eq!(
            host.heads.starts(),
            [DSV4F],
            "started with check-tiny, the turn and sp2's check still running"
        );
    }

    /// A profile giving nothing to predict from is refused with what is
    /// missing: no wait for an empty machine, and nothing preempted.
    #[tokio::test]
    async fn a_profile_with_nothing_to_predict_from_is_refused_and_preempts_nothing() {
        let db = sparks_db("models-host-refused").await;
        let mut bare = profile(QWEN, 1);
        bare.engine = cairn_inference::Engine::Command {
            start: "./serve.sh".into(),
            stop: None,
            description: None,
        };
        db.execute(
            "UPDATE inference_profiles SET body_json = ?1 WHERE id = ?2",
            params![serde_json::to_string(&bare).unwrap(), QWEN],
        )
        .await
        .unwrap();
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.run(SP1, "check", true, 40);

        request_with(&db, &host, QWEN, None, "agent-1", None, 1_000)
            .await
            .unwrap();
        let past =
            1_000 + (cairn_core::internal::fleet::models::room::DRAIN_BOUND_SECS as i64) * 1_000;
        pass(&db, &host, past).await.unwrap();
        let Phase::Failed { reason, .. } = phase(&db, QWEN).await else {
            panic!("the start is refused");
        };
        assert!(
            reason.starts_with("its memory need is unknown: its profile states no memory"),
            "{reason}"
        );
        assert!(host.heads.preempted.lock().unwrap().is_empty());
        assert!(host.heads.starts().is_empty());
    }
}
