use std::collections::HashMap;

use cairn_core::credentials::CredentialStore;
use cairn_core::internal::orchestrator::owned_workspace_settings::testing::*;
use cairn_core_base::identity::GitIdentity;
use serde_json::json;

#[test]
fn git_order_must_match_final_identities_and_updates_the_default() {
    let store: CredentialStore = CredentialStore {
        user_id: "test".into(),
        accounts: vec![],
        git_identities: ["a", "b"]
            .into_iter()
            .enumerate()
            .map(|(i, id)| GitIdentity {
                id: id.into(),
                label: id.into(),
                name: id.into(),
                email: format!("{id}@example.test"),
                sort_order: i as i32,
            })
            .collect(),
        project_overrides: Default::default(),
        retired_logins: vec![],
        config_dir: Default::default(),
    };
    let (_, baseline) = git_baseline(&store).unwrap();
    let (preview, next) =
        git_candidate(&store, &json!({"order": ["b", "a"]}), Some(&baseline)).unwrap();
    assert!(preview.requires_luv);
    assert_eq!(preview.after["precedence"], json!(["b", "a"]));
    assert_eq!(next[0].sort_order, 0);
    let mut additions = json!({
        "add": [{"label": "Work", "name": "Work Name", "email": "work@example.test"}],
        "order": ["new:1", "a", "b"]
    });
    let (preview, next) = git_candidate(&store, &additions, Some(&baseline)).unwrap();
    assert!(preview.requires_luv);
    assert_eq!(next[0].email, "work@example.test");
    assert_eq!(preview.after["precedence"], json!([next[0].id, "a", "b"]));
    additions["order"] = json!(["new:2", "a", "b"]);
    assert!(git_candidate(&store, &additions, Some(&baseline)).is_err());
    assert!(git_candidate(
        &store,
        &json!({"remove":["a"],"order":["a","b"]}),
        Some(&baseline)
    )
    .is_err());
    assert!(git_candidate(&store, &json!({}), Some("old baseline")).is_err());
    let signing = json!({"update": [{"id": "a", "signingKeyRef": "sentinel"}]});
    let error = git_candidate(&store, &signing, Some(&baseline))
        .err()
        .unwrap();
    assert_eq!(
        error,
        "Git identities carry no signing key; signing isn't configurable here."
    );
    assert!(!error.contains("sentinel"));
    assert_eq!(git_baseline(&store).unwrap().1, baseline);
}

#[test]
fn build_draft_preserves_argv_and_binds_launch_support() {
    let services = HashMap::new();
    let value = json!({"op":"upsert","name":"cache","config":{
        "enabled":true, "start":["cache", "--option=two words", ""]}});
    let (preview, next) = build_candidate(&services, &value, None, Some("no sandbox")).unwrap();
    assert_eq!(preview.after["cache"]["start"], value["config"]["start"]);
    assert!(preview.requires_luv);
    assert!(preview.consequences[0].contains("does not launch"));
    assert!(build_candidate(&services, &value, Some(&preview.from_digest), None).is_err());
    let (preview, _) = build_candidate(
        &next,
        &json!({"op":"enable","name":"cache","enabled":false}),
        None,
        None,
    )
    .unwrap();
    assert!(!preview.requires_luv);
    assert!(preview.consequences[0].contains("not stopped"));
    for config in [
        json!({"start":["cache", "--token", "sentinel"]}),
        json!({"env":{"API_KEY":"sentinel"}}),
        json!({"env":{"AWS_SECRET_ACCESS_KEY":"sentinel"}}),
        json!({"launchEnv":{"AWS_ACCESS_KEY_ID":"sentinel"}}),
        json!({"launchEnv":{"CACHE_URL":"redis://:sentinel@host"}}),
        json!({"start":["cache", "--endpoint=redis://user:sentinel@host"]}),
        json!({"ready":{"command":["cache", "redis://sentinel@host"]}}),
        json!({"ready":{"roundTrip":["cache", "--secret-access-key=sentinel"]}}),
        json!({"start":["cache", "\u{202e}"]}),
        json!({"launchEnv":{"PASSWORD":"sentinel"}}),
    ] {
        let err = build_candidate(
            &services,
            &json!({"op":"upsert","name":"cache","config":config}),
            None,
            None,
        )
        .err()
        .unwrap();
        assert!(!err.contains("sentinel"));
    }
}
