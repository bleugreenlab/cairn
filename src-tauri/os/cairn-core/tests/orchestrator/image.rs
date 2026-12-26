use cairn_core::internal::orchestrator::image::*;

mod tests {
    pub use super::testing::*;

    use cairn_core::models::UpdateSettings;

    use cairn_core::internal::orchestrator::Orchestrator;

    use cairn_models::interface::image::ImageRequest;
    use cairn_models::interface::image::ImageResult;
    use cairn_models::interface::SelectedOffer;

    use std::time::Duration;
    async fn draw(
        orch: &Orchestrator,
        model: Option<&str>,
        provider: Option<&str>,
    ) -> Result<(ImageResult, SelectedOffer), String> {
        let orch = orch.clone();
        let model = model.map(str::to_string);
        let provider = provider.map(str::to_string);
        tokio::task::spawn_blocking(move || {
            orch.draw_blocking(
                None,
                model.as_deref(),
                provider.as_deref(),
                &ImageRequest::new("a lighthouse at dusk"),
                Duration::from_secs(5),
            )
        })
        .await
        .unwrap()
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_named_model_draws_on_its_own_provider_and_returns_the_bytes() {
        let (orch, studio, key) = workspace().await;
        let (result, offer) = draw(&orch, Some("gpt-image-1"), None).await.unwrap();
        assert_eq!(offer.provider, key);
        assert_eq!(offer.model, "gpt-image-1");
        assert_eq!(result.images.len(), 1);
        assert_eq!(result.images[0].bytes, PNG);
        assert_eq!(result.images[0].media_type, "image/png");
        assert_eq!(result.provenance.provider, key);
        let posts = studio.posts.lock().unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].0, key);
        assert_eq!(posts[0].1["model"], "gpt-image-1");
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn the_workspace_default_answers_only_a_request_that_names_no_model() {
        let (orch, studio, _) = workspace().await;
        let refused = draw(&orch, None, None).await.unwrap_err();
        assert!(refused.contains("`imageModel`"), "{refused}");
        assert_eq!(studio.count(), 0, "an unset default is the off switch");

        orch.update_settings(UpdateSettings {
            image_model: Some(Some("gpt-image-1".into())),
            ..Default::default()
        })
        .unwrap();
        let (_, offer) = draw(&orch, None, None).await.unwrap();
        assert_eq!(offer.model, "gpt-image-1");

        let refused = draw(&orch, Some("no-such-model"), None).await.unwrap_err();
        assert!(refused.contains("no-such-model"), "{refused}");
        assert_eq!(
            studio.count(),
            1,
            "a named model is never answered by another"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_provider_that_does_not_offer_the_model_is_refused_before_any_call() {
        let (orch, studio, _) = workspace().await;
        let refused = draw(&orch, Some("gpt-image-1"), Some("openrouter"))
            .await
            .unwrap_err();
        assert!(refused.contains("gpt-image-1"), "{refused}");
        assert_eq!(studio.count(), 0);
    }
}
