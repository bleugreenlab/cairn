use super::*;
use cairn_core_base::services::testing::CapturingEmitter;

#[tokio::test]
async fn shared_start_retries_without_an_artifact_plane_or_remote_manager() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::LocalDb;
    use cairn_core_base::storage::SearchIndex;
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("startup.db"))
            .await
            .unwrap(),
    );
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db, search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    {
        let mut projection = orch.fleet.drain_projection.lock().unwrap();
        projection.initialized = false;
        projection.initialization_error = None;
    }
    assert!(orch
        .fleet
        .executor_artifact_builds
        .lock()
        .unwrap()
        .is_empty());
    std::fs::write(temp.path().join("settings.yaml"), "buildSlots: [").unwrap();
    tokio::time::pause();
    start(&orch);
    assert!(!orch.fleet.drain_projection_initialized());
    assert!(orch.fleet.drain_initialization_error().is_some());
    tokio::task::yield_now().await;
    std::fs::write(temp.path().join("settings.yaml"), "buildSlots: {}\n").unwrap();
    assert!(cairn_config::settings::read_fleet_strict(temp.path()).is_ok());
    // WHY: advancing tokio's paused clock makes the retry runnable but does not guarantee its
    // task completes before this task is scheduled again.
    let recovered = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !orch.fleet.drain_projection_initialized() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(
        recovered.is_ok(),
        "authoritative retry did not recover: {:?}",
        orch.fleet.drain_initialization_error()
    );
    assert!(orch.fleet.drain_initialization_error().is_none());
    assert!(!orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
}

#[test]
fn malformed_settings_close_admission_and_surface_an_operator_hold_until_repaired() {
    let temp = tempfile::tempdir().unwrap();
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let emitter = Arc::new(CapturingEmitter::new());
    let source = InitializationSource {
        fleet: Arc::downgrade(&fleet),
        config_dir: temp.path().into(),
        emitter: emitter.clone(),
        opened_at: 1,
    };
    std::fs::write(temp.path().join("settings.yaml"), "buildSlots: [").unwrap();
    assert!(load(temp.path(), &fleet, emitter.as_ref()).is_err());
    assert!(fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
    let holds = source.holds("project");
    assert_eq!(holds.len(), 1);
    let next_start = InitializationSource {
        fleet: Arc::downgrade(&fleet),
        config_dir: temp.path().into(),
        emitter: emitter.clone(),
        opened_at: 2,
    };
    assert_ne!(
        next_start.holds("project")[0].id,
        holds[0].id,
        "a dismissed notice does not silence the next start's"
    );
    assert!(emitter
        .events_named("db-change")
        .iter()
        .any(|event| event["table"] == cairn_core::notifications::HOLDS_TABLE));
    assert!(source.override_hold("unrelated").is_err());
    assert!(source.override_hold(&holds[0].id).is_err());
    assert!(fleet.is_drained("detached-id"));
    std::fs::write(temp.path().join("settings.yaml"), "buildSlots: {}\n").unwrap();
    source.override_hold(&holds[0].id).unwrap();
    assert!(source.holds("project").is_empty());
    assert!(fleet.drain_initialization_error().is_none());
    assert!(!fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
}
