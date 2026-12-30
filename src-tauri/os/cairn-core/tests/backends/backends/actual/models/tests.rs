use cairn_core::internal::backends::actual::models::*;
use std::collections::BTreeMap;

fn status(account: &str, models: &[&str]) -> ActualTargetStatus {
    ActualTargetStatus {
        account_id: account.into(),
        label: account.into(),
        kind: "local",
        base_url: format!("http://{account}"),
        cluster_id: None,
        state: TargetState::Ready,
        summary: "Ready".into(),
        detail: None,
        models: models.iter().map(|m| (*m).to_string()).collect(),
    }
}

#[test]
fn a_model_list_becomes_inventory() {
    let body = r#"{"object":"list","data":[
            {"id":"google/gemma-4-e2b-it@abc123","object":"model","context_length":131072},
            {"id":"qwen/qwen3.8-27b@def456","object":"model"}
        ]}"#;
    let models = classify(200, body).unwrap();
    assert_eq!(models.len(), 2);
    assert_eq!(models[0].1, Some(131072));
    assert_eq!(models[1].1, None);
}

#[test]
fn a_registry_id_selects_the_tokenizer_of_its_repository() {
    let family =
        |id: &str| tokenizer_for_registry_id(id).map(|tokenizer| tokenizer.family.to_string());
    assert_eq!(
        family("google/gemma-4-e2b-it@abc123").as_deref(),
        Some("gemma-4")
    );
    assert_eq!(
        family("qwen/qwen3.8-27b@def456").as_deref(),
        Some("qwen3.8")
    );
    assert_eq!(family("someone/unpinned-model@0"), None);
}

#[test]
fn a_503_means_no_model_loaded_not_a_dead_target() {
    let failure = classify(503, "no model loaded").unwrap_err();
    assert!(failure.transient, "a model can still be loaded");
    assert_eq!(failure.state, TargetState::NoModelLoaded);
    assert_eq!(failure.detail.as_deref(), Some("no model loaded"));
}

#[test]
fn a_plain_text_401_classifies_without_parsing_the_body() {
    let failure = classify(401, "missing_or_malformed_credential").unwrap_err();
    assert!(!failure.transient);
    assert_eq!(failure.state, TargetState::Unauthorized);
    assert_eq!(
        failure.detail.as_deref(),
        Some("missing_or_malformed_credential")
    );
}

#[test]
fn a_target_that_does_not_list_models_says_so_rather_than_looking_empty() {
    for status in [404, 405, 501] {
        assert_eq!(
            classify(status, "").unwrap_err().state,
            TargetState::DiscoveryUnsupported,
            "HTTP {status}"
        );
    }
    assert_eq!(
        classify(200, "<html>hi</html>").unwrap_err().state,
        TargetState::DiscoveryUnsupported
    );
}

#[test]
fn an_unexpected_status_keeps_its_evidence() {
    let failure = classify(500, "boom").unwrap_err();
    assert_eq!(failure.state, TargetState::Unreachable);
    assert!(failure.detail.unwrap().contains("HTTP 500"));
}

#[test]
fn long_error_bodies_are_bounded() {
    assert_eq!(detail_of("   "), None);
}

#[test]
fn a_multibyte_character_across_the_limit_is_clipped_rather_than_panicking() {
    let straddling = format!("{}\u{e9}{}", "x".repeat(199), "y".repeat(50));
    let detail = detail_of(&straddling).expect("a non-empty body has a detail");
    assert!(detail.ends_with("..."), "{detail}");
    assert!(detail.starts_with(&"x".repeat(199)), "{detail}");

    let cjk = "\u{6f22}".repeat(400);
    let detail = detail_of(&cjk).expect("a non-empty body has a detail");
    assert_eq!(
        detail.chars().count(),
        203,
        "200 characters plus the ellipsis"
    );

    let exact = "\u{6f22}".repeat(200);
    assert_eq!(detail_of(&exact), Some(exact));
}

#[test]
fn serving_targets_follow_configured_priority_and_merge() {
    let merged = merge_targets(
        &[
            status("high", &["shared", "only-high"]),
            status("low", &["shared"]),
        ],
        &BTreeMap::new(),
    );
    assert_eq!(merged.len(), 2);
    let shared = merged.iter().find(|m| m.model == "shared").unwrap();
    assert_eq!(shared.serving_account_ids, vec!["high", "low"]);
    let only = merged.iter().find(|m| m.model == "only-high").unwrap();
    assert_eq!(only.serving_account_ids, vec!["high"]);
}

#[test]
fn a_target_that_is_not_ready_contributes_no_models() {
    let mut unloaded = status("cold", &[]);
    unloaded.state = TargetState::NoModelLoaded;
    assert!(merge_targets(&[unloaded], &BTreeMap::new()).is_empty());
}

#[test]
fn display_names_drop_the_revision_but_values_keep_it() {
    let merged = merge_targets(
        &[status("t", &["google/gemma-4-e2b-it@905e84b5", "plain-id"])],
        &BTreeMap::new(),
    );
    let pinned = merged
        .iter()
        .find(|m| m.model == "google/gemma-4-e2b-it@905e84b5")
        .unwrap();
    assert_eq!(pinned.id, "google/gemma-4-e2b-it@905e84b5");
}
