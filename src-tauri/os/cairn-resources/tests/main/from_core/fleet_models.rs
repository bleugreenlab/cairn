use cairn_fleet::models::testing::*;

mod host {
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Mutex;

    use cairn_common::executor_protocol::{DeploymentOperation, MachineModelResident, MachineRole};
    use cairn_db::turso::params;
    use cairn_inference::control::Phase;

    use super::pool;
    use cairn_core::internal::surface_testing::sparks_db;
    use cairn_core_base::storage::LocalDb;
    use cairn_fleet::models::records::testing::{phase, profile, FakeHeads, DSV4F, QWEN, SP1, SP2};
    use cairn_fleet::models::records::Heads;
    use cairn_fleet::models::requests::RequestState;
    use cairn_fleet::models::{
        by_hand, deployment_use_with, pass, pin_inner, pin_with, preference_with, release_with,
        request_with, status_with, store, unload_with, view_with, DeploymentUse, Host,
        ModelPlacement, PinTarget,
    };
    use cairn_fleet::pools::Pool;
    use cairn_inference::DeploymentId;

    const GIB: u64 = 1 << 30;
    const SPARKS: &str = "bginf-sp1+bginf-sp2";

    #[derive(Default)]
    struct FakeHost {
        heads: FakeHeads,
        models: ModelPlacement,
        pools: Vec<Pool>,
        published: Mutex<HashMap<String, Vec<MachineModelResident>>>,
        before_any_start: Mutex<HashMap<String, Vec<MachineModelResident>>>,
    }

    impl Host for FakeHost {
        fn heads(&self) -> &dyn Heads {
            &self.heads
        }
        fn inference(&self) -> &dyn cairn_fleet::models::DeploymentControl {
            &cairn_inference_host::InferenceHost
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
            if self.heads.starts().is_empty() {
                *self.before_any_start.lock().unwrap() = by_machine.clone();
            }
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

        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use cairn_fleet::models::inventory::load_inventory;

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
                serde_json::to_string(&cairn_fleet::models::records::testing::split_timing())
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
            cairn_core::surface_testing::surface_ports(),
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
        let now = cairn_fleet::unix_time_ms() as i64;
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
                    leftover: Default::default(),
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
            let view = cairn_fleet::models::view_with(&db, &host).await.unwrap();
            assert_eq!(
                view.routes[DSV4F][&VerbKind::Complete],
                DeploymentId::from(DSV4F)
            );
            *orch.fleet.models.book.lock().await = host.models.book.lock().await.clone();

            let before = cairn_fleet::unix_time_ms() as i64;
            let models = read();
            let model = models.iter().find(|model| model.model == DSV4F).unwrap();
            let availability = model.availability.as_ref().unwrap();
            let after = cairn_fleet::unix_time_ms() as i64;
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
                assert!(elapsed <= (cairn_fleet::unix_time_ms() as i64 - requested) as u64);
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

    #[tokio::test]
    async fn an_unpromoted_generated_profile_is_not_acquired_until_a_pass_promotes_it() {
        use cairn_fleet::models::inventory::load_inventory;
        use cairn_fleet::models::records::digest;
        let db = sparks_db("models-unpromoted-generated").await;
        db.execute("INSERT INTO inference_generations
            (id,project_id,job_id,node_uri,model,pool,state,draft_profile,draft_written_at,started_at)
            VALUES ('g','p','j','cairn://p/p/1/1/g',?1,?2,'failed',?1,1,1)",
            (DSV4F, SPARKS)).await.unwrap();
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        store::save_preference(
            &db,
            &SPARKS.into(),
            &cairn_fleet::models::Preference {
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
        use cairn_core::internal::orchestrator::inference::{write_inventory, Authoring, Removals};
        use cairn_fleet::models::inventory::load_inventory;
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
        let handle = cairn_fleet::models::request_selection_with(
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
        assert!(cairn_fleet::models::request_selection_with(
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

    #[tokio::test]
    async fn bound_work_is_held_before_a_start_is_sent() {
        use cairn_common::executor_protocol::{
            MachineMemory, ResourceReservation, ResourceReservationSource,
        };
        use cairn_common::wire_vocabulary::Measurement;

        let db = sparks_db("models-host-start-published").await;
        footprint(&db, 100).await;
        let host = sparks();
        host.heads.attach(SP1, 110, 0);
        host.heads.attach(SP2, 110, 0);
        request_with(&db, &host, DSV4F, None, "agent-1", None, 1_000)
            .await
            .unwrap();
        assert_eq!(host.heads.starts(), [DSV4F]);

        let seen = host.before_any_start.lock().unwrap().clone();
        for machine in [SP1, SP2] {
            let (_, mut entry) =
                cairn_fleet::testing::fleet_entry_at(machine, "linux", 0, &[], 1_000);
            std::sync::Arc::make_mut(&mut entry.health).machine.memory = Measurement::measured(
                1_000,
                MachineMemory {
                    total_bytes: 122 * GIB,
                    available_bytes: 110 * GIB,
                },
            );
            entry.model_residents = seen[machine].clone();
            let demand = ResourceReservation {
                memory_bytes: 20 * GIB,
                source: ResourceReservationSource::Learned,
                ..ResourceReservation::default()
            };
            assert!(
                cairn_fleet::connection::model_room_rejection(&entry, Some(&demand), true)
                    .is_some(),
                "{machine} still read {} when the start was sent",
                entry.model_residents[0].phase
            );
        }
    }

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

        let past = 1_000 + (cairn_fleet::models::room::DRAIN_BOUND_SECS as i64) * 1_000;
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

    const DEEPSEEK_SETTLED: u64 = 218_211_280_232;
    const DEEPSEEK_PEAK: u64 = 225_343_778_216;
    const EMBED: &str = "nemotron-embed";

    async fn mac_load(db: &LocalDb, deployment: &str, settled: u64, peak: Option<u64>) {
        let on = |bytes: u64| format!("{{\"{SP1}\":{bytes}}}");
        db.execute(
            "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms,
                footprint_json, footprint_source, peak_json)
             VALUES (?1, ?1, 0, 1, 'healthy', 54000, ?2, 'engine_tree', ?3)",
            params![deployment, on(settled), peak.map(on)],
        )
        .await
        .unwrap();
    }

    async fn become_healthy(db: &LocalDb, deployment: &str) {
        let healthy = Phase::Healthy {
            since_ms: 1_500,
            load_ms: None,
        };
        db.execute(
            "INSERT OR REPLACE INTO inference_deployment_state
               (deployment_id, phase_json, command_id, updated_at)
             VALUES (?1, ?2, NULL, 1500)",
            params![deployment, serde_json::to_string(&healthy).unwrap()],
        )
        .await
        .unwrap();
    }

    async fn busy_mac(name: &str, recorded_peak: Option<u64>) -> (LocalDb, FakeHost) {
        use cairn_fleet::models::records::testing::deployment;
        use cairn_inference::fit::{Arch, HwMemory, MachineHw};
        use cairn_inference::AcceleratorFamily;

        let db = sparks_db(name).await;
        let bodies = [
            (
                "inference_models",
                serde_json::to_string(&cairn_inference::Model::named(EMBED)).unwrap(),
            ),
            (
                "inference_profiles",
                serde_json::to_string(&profile(EMBED, 1)).unwrap(),
            ),
            (
                "inference_deployments",
                serde_json::to_string(&cairn_inference::Deployment {
                    api_port: 8_002,
                    ..deployment(EMBED, &[SP1])
                })
                .unwrap(),
            ),
            (
                "inference_deployments",
                serde_json::to_string(&cairn_inference::Deployment {
                    api_port: 8_003,
                    profile: QWEN.into(),
                    ..deployment("deepseek-v41", &[SP1])
                })
                .unwrap(),
            ),
        ];
        for ((table, body), id) in bodies.iter().zip([EMBED, EMBED, EMBED, "deepseek-v41"]) {
            db.execute(
                format!(
                    "INSERT INTO {table} (id, source, body_json, created_at, updated_at)
                     VALUES (?1, 'cairn', ?2, 0, 0)"
                ),
                params![id, body.clone()],
            )
            .await
            .unwrap();
        }
        mac_load(&db, "deepseek-v41", DEEPSEEK_SETTLED, recorded_peak).await;
        mac_load(&db, EMBED, 2_911_734_808, Some(3_233_991_704)).await;
        mac_load(&db, QWEN, 27 * GIB, None).await;
        let host = sparks();
        host.heads.attach(SP1, 240, 0);
        host.heads.attach(SP2, 110, 0);
        let mac = MachineHw {
            name: SP1.into(),
            family: AcceleratorFamily::Apple,
            gpu: "Apple M5 Ultra".into(),
            memory: HwMemory::Unified { total: 256 * GIB },
            arch: Arch::Aarch64,
            wired_limit: Some(240 * GIB),
        };
        host.heads
            .readings
            .lock()
            .unwrap()
            .get_mut(SP1)
            .unwrap()
            .usable_bytes = Some(mac.usable_bytes().unwrap());
        for id in ["deepseek-v41", EMBED] {
            by_hand(&db, &host, id, "operator", true, 1_000)
                .await
                .unwrap();
            become_healthy(&db, id).await;
        }
        pass(&db, &host, 2_000).await.unwrap();
        assert_eq!(host.models.book.lock().await.state.residents.len(), 2);
        (db, host)
    }

    #[tokio::test]
    async fn a_mac_keeps_a_large_model_and_an_embedder_and_refuses_a_third_beside_them() {
        let (db, host) = busy_mac("models-host-mac", Some(DEEPSEEK_PEAK)).await;
        let published = host.published.lock().unwrap()[SP1].clone();
        let held = |id: &str| {
            published
                .iter()
                .find(|r| r.deployment == id)
                .unwrap()
                .held_bytes
        };
        assert_eq!(
            held("deepseek-v41"),
            Some(DEEPSEEK_SETTLED),
            "batches see what a healthy model holds, not its peak"
        );
        let refused = by_hand(&db, &host, QWEN, "operator", true, 3_000)
            .await
            .unwrap_err();
        assert!(
            refused.contains(
                "needs 27.0 GiB beside deepseek-v41, nemotron-embed holding 212.9 GiB, more than the 217.6 GiB models may take there"
            ),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn a_peak_its_engine_reaches_after_the_load_was_recorded_still_counts() {
        use cairn_common::executor_protocol::EngineMemoryState;
        use cairn_fleet::models::records::testing::engine;

        let (db, host) = busy_mac("models-host-live-peak", None).await;
        let mut live = engine(
            "deepseek-v41",
            EngineMemoryState::Complete,
            Some(DEEPSEEK_SETTLED),
        );
        live.peak_bytes = Some(DEEPSEEK_PEAK);
        host.heads.apple(SP1, vec![live]);
        let refused = by_hand(&db, &host, QWEN, "operator", true, 3_000)
            .await
            .unwrap_err();
        assert!(refused.contains("holding 212.9 GiB"), "{refused}");
    }

    #[tokio::test]
    async fn a_start_waits_for_memory_running_builds_are_still_owed() {
        let db = sparks_db("models-host-owed").await;
        settled_footprint(&db, QWEN, &[SP1], 90).await;
        let host = sparks();
        host.heads.attach(SP1, 100, 0);
        host.heads.attach(SP2, 110, 0);
        host.heads.run(SP1, "compile", true, 15);
        host.heads.owe(SP1, 40);
        by_hand(&db, &host, QWEN, "operator", true, 1_000)
            .await
            .unwrap();
        let past = 1_000 + (cairn_fleet::models::room::DRAIN_BOUND_SECS as i64) * 1_000;
        pass(&db, &host, past).await.unwrap();
        assert!(host.heads.starts().is_empty());
        assert!(host.heads.preempted.lock().unwrap().is_empty());
        host.heads.owe(SP1, 0);
        pass(&db, &host, past + 5_000).await.unwrap();
        assert_eq!(host.heads.starts(), [QWEN]);
    }

    #[tokio::test]
    async fn a_start_or_pin_beside_a_verification_is_refused_naming_it() {
        let db = sparks_db("models-host-verifying").await;
        settled_footprint(&db, DSV4F, &[SP1, SP2], 40).await;
        settled_footprint(&db, QWEN, &[SP1], 20).await;
        let host = sparks();
        for machine in [SP1, SP2] {
            host.heads.attach(machine, 110, 0);
            host.heads.usable(machine, 100);
        }
        pin_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "verify:v1",
            1_000,
        )
        .await
        .unwrap();
        let started = by_hand(&db, &host, QWEN, "operator", true, 2_000)
            .await
            .unwrap_err();
        let qwen = || PinTarget::Deployment(QWEN.into());
        let pinned = pin_with(&db, &host, qwen(), "agent", 2_000)
            .await
            .unwrap_err();
        for refused in [started, pinned] {
            assert!(refused.contains("held by verification v1"), "{refused}");
        }
        pin_inner(&db, &host, qwen(), "operator", true, 3_000)
            .await
            .unwrap();
        let pins = store::load_pins(&db).await.unwrap();
        assert_eq!(
            pins[&DeploymentId::from(DSV4F)].pin.holder,
            "verify:v1",
            "an outranking pin that fits leaves the verification running"
        );
        let residents = |host: &FakeHost| {
            host.models
                .book
                .try_lock()
                .unwrap()
                .state
                .residents
                .contains_key(&DeploymentId::from(QWEN))
        };
        assert!(!residents(&host));
        release_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "verify:v1",
            false,
            4_000,
        )
        .await
        .unwrap();
        assert!(residents(&host), "placed once the verification ends");
    }

    #[tokio::test]
    async fn a_requested_start_waits_out_a_verification_and_then_goes() {
        waits_out_a_verification("models-host-withheld-request", false).await;
    }

    #[tokio::test]
    async fn a_start_by_hand_waits_out_a_verification_and_then_goes() {
        waits_out_a_verification("models-host-withheld-by-hand", true).await;
    }

    async fn waits_out_a_verification(name: &str, started_by_hand: bool) {
        let db = sparks_db(name).await;
        settled_footprint(&db, DSV4F, &[SP1, SP2], 40).await;
        settled_footprint(&db, QWEN, &[SP1], 20).await;
        let host = sparks();
        for (machine, free) in [(SP1, 10), (SP2, 110)] {
            host.heads.attach(machine, free, 0);
            host.heads.usable(machine, 100);
        }
        if started_by_hand {
            by_hand(&db, &host, QWEN, "operator", true, 1_000)
                .await
                .unwrap();
        } else {
            request_with(&db, &host, QWEN, None, "agent-1", None, 1_000)
                .await
                .unwrap();
        }
        let publishes_qwen = || {
            host.published.lock().unwrap()[SP1]
                .iter()
                .any(|r| r.deployment == QWEN)
        };
        assert_eq!(phase(&db, QWEN).await.label(), "reserving");
        assert!(publishes_qwen());
        pin_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "verify:v1",
            2_000,
        )
        .await
        .unwrap();

        host.heads.attach(SP1, 110, 0);
        host.heads.usable(SP1, 100);
        pass(&db, &host, 3_000).await.unwrap();
        become_healthy(&db, DSV4F).await;
        let later = 3_000 + 20 * 60_000;
        cairn_inference_host::inference_control::tick(
            &db,
            &host.heads,
            &mut Default::default(),
            later,
        )
        .await
        .unwrap();
        assert_eq!(
            phase(&db, QWEN).await.label(),
            "reserving",
            "its time limit does not run, even with no placement pass since"
        );
        pass(&db, &host, later).await.unwrap();
        assert_eq!(host.heads.starts(), [DSV4F]);
        let Phase::Reserving {
            waiting_on,
            withheld: true,
            ..
        } = phase(&db, QWEN).await
        else {
            panic!("the start is kept, not dropped");
        };
        assert!(waiting_on.unwrap().contains("verification v1"));
        assert!(!publishes_qwen(), "it holds no room back from batches");

        release_with(
            &db,
            &host,
            PinTarget::Deployment(DSV4F.into()),
            "verify:v1",
            false,
            3_000 + 21 * 60_000,
        )
        .await
        .unwrap();
        assert_eq!(host.heads.starts(), [DSV4F, QWEN]);
    }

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
        let stored = cairn_fleet::models::store::load_preferences(&db)
            .await
            .unwrap();
        assert_eq!(
            stored[&cairn_fleet::pools::PoolKey::from(SPARKS)]
                .warm_model
                .as_deref(),
            Some("dsv4f-tp2")
        );
    }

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
        assert_eq!(view.requests.len(), cairn_fleet::models::ANSWERED_SHOWN);
        assert_eq!(view.requests.last().unwrap().request.at, 1_999);
        let status = status_with(&db, &host, handle.id).await.unwrap();
        assert_eq!(status.request.state, RequestState::Ready { at: 1_000 });
    }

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

        let past = 1_000 + (cairn_fleet::models::room::DRAIN_BOUND_SECS as i64) * 1_000;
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
        let past = 1_000 + (cairn_fleet::models::room::DRAIN_BOUND_SECS as i64) * 1_000;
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
