//! Moved from cairn-core `orchestrator/model_defaults.rs` (`tests`).

use cairn_core::internal::orchestrator::model_defaults::testing::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::UpdateSettings;

async fn read(orch: &Orchestrator, uri: &str) -> String {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    cairn_resources::testing::read_cairn_resource(orch, &request, uri).await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_decide_preview_and_page_show_the_configured_decision_model() {
    let orch = decision_workspace().await;
    let unset = read(&orch, "cairn://models/selection?verb=decide").await;
    assert!(
        unset.contains("No `decisionModel` is set, so the catalog's best decision offer"),
        "{unset}"
    );
    assert!(unset.contains("Chosen: `openrouter/"), "{unset}");
    let page = read(&orch, "cairn://models/decide").await;
    assert!(page.contains("Workspace default: none"), "{page}");

    orch.update_settings(decision_model(Some("openrouter/typesafe/jev-1.14")))
        .unwrap();
    let set = read(&orch, "cairn://models/selection?verb=decide").await;
    assert!(
        set.contains("The workspace's `decisionModel`, [openrouter/typesafe/jev-1.14], for decide"),
        "{set}"
    );
    assert!(
        set.contains("Chosen: `openrouter/typesafe/jev-1.14`"),
        "{set}"
    );
    let page = read(&orch, "cairn://models/decide").await;
    assert!(
        page.contains("Workspace default: `openrouter/typesafe/jev-1.14` (`decisionModel`), which"),
        "{page}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stored_decision_model_whose_provider_goes_away_still_loads_and_says_so() {
    let orch = decision_workspace().await;
    orch.update_settings(decision_model(Some("openrouter/typesafe/jev-1.14")))
        .unwrap();
    uninstall(&orch, "openrouter");

    assert_eq!(
        cairn_core::config::settings::load_settings(&orch.config_dir)
            .decision_model
            .as_deref(),
        Some("openrouter/typesafe/jev-1.14"),
        "loading never checks or rewrites it"
    );
    let page = read(&orch, "cairn://models/decide").await;
    assert!(page.contains("does not resolve now"), "{page}");
    assert!(page.contains("openrouter is not installed"), "{page}");
    let preview = read(&orch, "cairn://models/selection?verb=decide").await;
    assert!(preview.contains("Refused: "), "{preview}");
    assert!(preview.contains("openrouter is not installed"), "{preview}");

    // Saving it unchanged, or anything else, is never blocked by it.
    orch.update_settings(decision_model(Some("openrouter/typesafe/jev-1.14")))
        .unwrap();
    orch.update_settings(UpdateSettings {
        max_thinking_tokens: Some(Some(2048)),
        ..Default::default()
    })
    .unwrap();
    orch.update_settings(decision_model(None)).unwrap();
    assert_eq!(orch.get_settings().decision_model, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_image_model_nothing_serves_is_refused_and_a_stored_one_survives_its_provider() {
    let (orch, _, key) = cairn_core::internal::orchestrator::image::testing::workspace().await;
    let refused = orch
        .update_settings(UpdateSettings {
            image_model: Some(Some("no-such-image-model".into())),
            ..Default::default()
        })
        .unwrap_err();
    assert!(refused.contains("`imageModel`"), "{refused}");
    assert!(refused.contains("no-such-image-model"), "{refused}");
    assert!(
        refused.contains("Offers that serve image now: "),
        "{refused}"
    );
    assert!(refused.contains(&format!("{key}/gpt-image-1")), "{refused}");
    assert_eq!(orch.get_settings().image_model, None);

    orch.update_settings(UpdateSettings {
        image_model: Some(Some("gpt-image-1".into())),
        ..Default::default()
    })
    .unwrap();
    uninstall(&orch, &key);
    assert_eq!(
        orch.get_settings().image_model.as_deref(),
        Some("gpt-image-1")
    );
    let page = read(&orch, "cairn://models/image").await;
    assert!(
        page.contains("Default: `gpt-image-1` (`imageModel`) does not resolve now"),
        "{page}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_speech_model_nothing_serves_is_refused_and_a_stored_one_survives_its_provider() {
    use cairn_core::internal::orchestrator::speak::testing::{workspace, Voicebox};
    let (orch, _, key) = workspace(Voicebox::new(&[b"x"], std::time::Duration::ZERO)).await;
    let refused = orch
        .update_settings(UpdateSettings {
            speech_model: Some(Some("no-such-voice-model".into())),
            ..Default::default()
        })
        .unwrap_err();
    assert!(refused.contains("`speechModel`"), "{refused}");
    assert!(refused.contains("no-such-voice-model"), "{refused}");
    assert!(
        refused.contains(&format!("Offers that serve speak now: {key}/tts-1")),
        "{refused}"
    );
    assert_eq!(orch.get_settings().speech_model, None);

    orch.update_settings(UpdateSettings {
        speech_model: Some(Some("tts-1".into())),
        ..Default::default()
    })
    .unwrap();
    uninstall(&orch, &key);
    assert_eq!(orch.get_settings().speech_model.as_deref(), Some("tts-1"));
    let page = read(&orch, "cairn://models/speak").await;
    assert!(
        page.contains("Default: `tts-1` (`speechModel`) does not resolve now"),
        "{page}"
    );
}
