use std::path::PathBuf;

use cairn_config::served_api::ServedApiSettings;
use cairn_core::internal::orchestrator::served_api::listener::candidate::testing::*;
use cairn_core::internal::orchestrator::served_api::listener::{flag, set_lan_access};
use serde_json::json;

#[test]
fn stale_served_api_candidate_does_not_overwrite_native_lan_change() {
    let dir = tempfile::tempdir().unwrap();
    let (_, from_digest) = projection(&ServedApiSettings::default(), flag().as_deref()).unwrap();
    let candidate = settings_candidate(
        ServedApiSettings {
            load_wait_secs: Some(100),
            ..Default::default()
        },
        json!({"loadWaitSecs":100}),
        from_digest,
    );
    let native = set_lan_access(dir.path(), true, 8999).unwrap();
    assert_eq!(commit(candidate, dir.path(), &[]).unwrap_err(), STALE);
    assert_eq!(saved(dir.path()).unwrap(), native);
}

#[test]
fn served_api_tls_rejects_agent_scratch_and_unresolved_roots() {
    let scratch = tempfile::tempdir().unwrap();
    let key = scratch.path().join("agent-scratch").join("tls.key");
    std::fs::create_dir(key.parent().unwrap()).unwrap();
    std::fs::write(&key, "sentinel private material").unwrap();
    let canonical = canonical_file(key.to_str().unwrap(), "keyPath").unwrap();
    assert!(
        checked_key(&canonical, &[scratch.path().join("agent-scratch")])
            .unwrap_err()
            .contains("agent-reachable")
    );
    assert!(
        checked_key(&canonical, &[PathBuf::from("unresolved-relative-root")])
            .unwrap_err()
            .contains("unresolved")
    );
    let outside = tempfile::tempdir().unwrap();
    checked_key(&canonical, &[outside.path().to_path_buf()]).unwrap();
}

#[tokio::test]
async fn served_api_checks_an_external_colocated_checkout_root() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let volume = tempfile::tempdir().unwrap();
    let slots = volume.path().join(cairn_common::runtime::BUILD_SLOTS_DIR);
    let checkout = slots.join("project").join("slot-1").join("tree");
    std::fs::create_dir_all(&checkout).unwrap();
    let key = checkout.join("tls.key");
    let cert = volume.path().join("tls.pem");
    std::fs::write(&key, "not-read").unwrap();
    std::fs::write(&cert, "not-read").unwrap();
    let fleet_home = tempfile::tempdir().unwrap();
    cairn_config::settings::mutate_fleet(
        fleet_home.path(),
        |config| {
            config.colocated_build_root =
                Some(cairn_common::executor_paths::BuildRootDeclaration {
                    path: volume.path().to_path_buf(),
                    id: "external-test-volume".into(),
                });
            Ok(())
        },
        |_| {},
    )
    .unwrap();

    let inventory = live_roots_from(&orch, fleet_home.path()).await.unwrap();
    assert!(inventory.iter().any(|root| root == volume.path()));
    let mut settings: ServedApiSettings =
        serde_json::from_value(json!({"tls":{"certPath":cert,"keyPath":key}})).unwrap();
    let result = normalize(&mut settings, &inventory);
    assert!(matches!(result, Err(error) if error.contains("agent-reachable")));
}

#[test]
fn an_overridden_bind_is_saved_without_promising_a_rebind() {
    let current = ServedApiSettings::default();
    let next = ServedApiSettings {
        bind: Some("127.0.0.1:4321".into()),
        ..Default::default()
    };
    let lines = consequences(&current, &next, Some("0.0.0.0:8090")).join("\n");
    assert!(lines.contains("outside this machine"));
    assert!(lines.contains("TLS: off"));
    assert!(lines.contains("does not rebind"));
    assert!(!lines.contains("attempts to bind"));
    assert_ne!(
        projection(&current, None).unwrap().1,
        projection(&current, Some("0.0.0.0:8090")).unwrap().1
    );
}
