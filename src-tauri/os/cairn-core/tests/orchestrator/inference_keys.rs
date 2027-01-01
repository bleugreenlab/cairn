use cairn_common::security::registry::{registry, Detections};
use cairn_common::security::secret::SecretCategory;
use cairn_core::internal::orchestrator::inference_keys::testing::static_group;
use cairn_core::internal::orchestrator::inference_keys::{ensure, forget, key};
use cairn_core::security::secret_store::{break_for_test, open_for_test};
use cairn_inference::DeploymentId;

#[test]
fn a_key_is_minted_once_kept_and_replaced_only_after_it_is_forgotten() {
    open_for_test();
    let id = DeploymentId::from("keys-roundtrip");
    assert_eq!(key(&id).unwrap(), None);
    let minted = ensure(&id).unwrap();
    assert!(minted.expose().starts_with("cairn-inference-"));
    assert_eq!(ensure(&id).unwrap(), minted);
    assert_eq!(key(&id).unwrap(), Some(minted.clone()));
    assert_eq!(key(&DeploymentId::from("keys-other")).unwrap(), None);

    forget(&id).unwrap();
    assert_eq!(key(&id).unwrap(), None);
    forget(&id).unwrap();
    assert_ne!(ensure(&id).unwrap(), minted);
}

#[test]
fn a_kept_key_is_scrubbed_as_an_inference_deployment_key() {
    open_for_test();
    let id = DeploymentId::from("keys-scrub");
    let minted = ensure(&id).unwrap();
    let mut found = Detections::new();
    let scrubbed = registry()
        .snapshot()
        .scrub_str(&format!("the log said {}", minted.expose()), &mut found)
        .expect("the key is found");
    assert!(!scrubbed.contains(minted.expose()), "{scrubbed}");
    assert_eq!(
        found.entries()[0].category,
        Some(SecretCategory::InferenceDeploymentKey)
    );
}

#[test]
fn minting_and_forgetting_leave_mcp_witnesses_alone() {
    open_for_test();
    let server = "keys-witness";
    cairn_core::config::secrets::set_secret(server, "TOKEN", "mcp-secret-value").unwrap();
    let group = static_group(server).unwrap();
    let before = cairn_core::security::broker::store::group_generation(&group).unwrap();
    assert!(before.is_some());
    let id = DeploymentId::from(server);
    ensure(&id).unwrap();
    forget(&id).unwrap();
    assert_eq!(
        cairn_core::security::broker::store::group_generation(&group).unwrap(),
        before
    );
}

#[test]
fn an_unreadable_key_is_an_error_and_is_never_replaced() {
    open_for_test();
    let id = DeploymentId::from("keys-unreadable");
    let minted = ensure(&id).unwrap();
    let broken = break_for_test();
    assert!(key(&id).is_err());
    assert!(ensure(&id).is_err());
    assert!(forget(&id).is_err());
    drop(broken);
    assert_eq!(ensure(&id).unwrap(), minted);
}
