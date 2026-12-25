pub use cairn_core::internal::orchestrator::model_defaults::testing::*;
use cairn_core::internal::orchestrator::model_defaults::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::models::UpdateSettings;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_models::subscription::testing::TempHomes;
use std::sync::Arc;
#[test]
fn a_named_model_wins_over_the_default() {
    for verb in [DefaultedVerb::Image, DefaultedVerb::Speak] {
        assert_eq!(
            explicit_model(
                verb,
                Some(" openai/gpt-image-2 "),
                Some("recraft/recraft-v4")
            ),
            Ok("openai/gpt-image-2".to_string())
        );
    }
}
#[test]
fn an_omitted_or_blank_model_takes_the_default() {
    for requested in [None, Some(""), Some("   ")] {
        assert_eq!(
            explicit_model(DefaultedVerb::Image, requested, Some("recraft/recraft-v4")),
            Ok("recraft/recraft-v4".to_string())
        );
    }
}
#[test]
fn nothing_named_and_no_default_is_refused_naming_the_setting() {
    for default in [None, Some(""), Some("  ")] {
        let image = explicit_model(DefaultedVerb::Image, None, default).unwrap_err();
        assert!(image.contains("no image model"), "{image}");
        assert!(image.contains("`imageModel`"), "{image}");
        assert!(image.contains("Settings → Models → Images"), "{image}");

        let speech = explicit_model(DefaultedVerb::Speak, Some(" "), default).unwrap_err();
        assert!(speech.contains("no speech model"), "{speech}");
        assert!(speech.contains("`speechModel`"), "{speech}");
    }
}
async fn test_orchestrator() -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let db = LocalDb::open(root.join("orch.db")).await.unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(
        db_state,
        services,
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(Arc::new(TempHomes::new(config_dir.join("claude-profiles"))))
    .build()
}
#[tokio::test(flavor = "multi_thread")]
async fn the_saved_workspace_default_is_what_resolves() {
    let orch = test_orchestrator().await;
    let refused = orch
        .explicit_model_for(DefaultedVerb::Image, None)
        .unwrap_err();
    assert!(refused.contains("`imageModel`"), "{refused}");

    orch.store_settings_unchecked_for_test(UpdateSettings {
        image_model: Some(Some("codex/gpt-image-2".into())),
        speech_model: Some(Some("local-tts".into())),
        ..Default::default()
    });
    assert_eq!(
        orch.explicit_model_for(DefaultedVerb::Image, None),
        Ok("codex/gpt-image-2".to_string())
    );
    assert_eq!(
        orch.explicit_model_for(DefaultedVerb::Speak, Some("")),
        Ok("local-tts".to_string())
    );
    assert_eq!(
        orch.explicit_model_for(DefaultedVerb::Image, Some("openai/gpt-image-2")),
        Ok("openai/gpt-image-2".to_string())
    );

    orch.update_settings(UpdateSettings {
        image_model: Some(None),
        ..Default::default()
    })
    .unwrap();
    assert!(orch.explicit_model_for(DefaultedVerb::Image, None).is_err());
    assert_eq!(
        orch.explicit_model_for(DefaultedVerb::Speak, None),
        Ok("local-tts".to_string()),
        "clearing one default leaves the other"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_decision_model_nothing_installed_serves_is_refused_naming_what_does() {
    let orch = decision_workspace().await;
    let refused = orch
        .update_settings(decision_model(Some("typesafe/jev-1.14")))
        .unwrap_err();
    assert!(refused.contains("`decisionModel`"), "{refused}");
    assert!(refused.contains("typesafe is not installed"), "{refused}");
    assert!(
        refused.contains("Offers that serve decide now: openrouter/typesafe/jev-1.14"),
        "the same model's OpenRouter spelling comes first: {refused}"
    );
    assert_eq!(
        orch.get_settings().decision_model,
        None,
        "nothing was stored"
    );

    orch.update_settings(decision_model(Some(" openrouter/typesafe/jev-1.14 ")))
        .unwrap();
    assert_eq!(
        orch.get_settings().decision_model.as_deref(),
        Some("openrouter/typesafe/jev-1.14")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn an_unavailable_embedding_choice_is_saved_without_becoming_active() {
    let (orch, _, key) =
        cairn_core::internal::orchestrator::embed::testing::workspace_with_hub(Vec::new()).await;
    orch.with_embedding_settings_fence(true, || {
        orch.update_settings_under_fence(UpdateSettings {
            embedding_model: Some(Some("no-such-embedder".into())),
            ..Default::default()
        })
    })
    .await
    .unwrap();
    assert_eq!(
        orch.get_settings().embedding_model.as_deref(),
        Some("no-such-embedder")
    );
    assert!(orch.embedder().space().is_none());

    orch.with_embedding_settings_fence(true, || {
        orch.update_settings_under_fence(UpdateSettings {
            embedding_model: Some(Some("qwen/qwen3-embedding-4b".into())),
            ..Default::default()
        })
    })
    .await
    .unwrap();
    uninstall(&orch, &key);
    assert_eq!(
        orch.get_settings().embedding_model.as_deref(),
        Some("qwen/qwen3-embedding-4b")
    );
    assert!(orch
        .model_setting_refusal(ModelSetting::Embedding, "qwen/qwen3-embedding-4b")
        .is_some());
}
