use std::time::Duration;

use cairn_models::image::{admit, image, request_problems};
use cairn_models::interface::image::{
    CodexImageRoute, ImageCall, ImageCapabilities, ImageError, ImageRequest, ImageResult,
    ImageRoute, IMAGE_TIMEOUT,
};
use cairn_models::interface::{ModelScope, Models, OfferQuery, SelectedOffer};
use cairn_models::types::catalog::{self, VerbKind, Wire};

use super::model_defaults::DefaultedVerb;
use super::Orchestrator;

fn image_call<'a>(
    route: &'a ImageRoute,
    offer: &'a SelectedOffer,
    capabilities: &'a ImageCapabilities,
    request: &'a ImageRequest,
    timeout: Duration,
) -> ImageCall<'a> {
    ImageCall {
        route,
        model: &offer.model,
        capabilities,
        request,
        timeout,
    }
}

enum Drawer {
    Http(ImageRoute),
    Codex(cairn_models::image::codex::CodexImages),
}

impl Orchestrator {
    pub fn draw_blocking(
        &self,
        project_id: Option<&str>,
        model: Option<&str>,
        provider: Option<&str>,
        request: &ImageRequest,
        timeout: Duration,
    ) -> Result<(ImageResult, SelectedOffer), String> {
        let model = self.explicit_model_for(DefaultedVerb::Image, model)?;
        request_problems(request).map_err(|error| error.to_string())?;
        let scope = ModelScope {
            project_id: project_id.map(str::to_string),
        };
        let catalog = self
            .catalog(&scope)
            .map_err(|error| format!("the model catalog is unavailable: {error}"))?;
        let provider = provider.map(str::trim).filter(|key| !key.is_empty());
        let (offer, capabilities) = catalog
            .admitting_offer(
                OfferQuery {
                    requested: Some(&model),
                    provider,
                    ..OfferQuery::new(VerbKind::Image)
                },
                |offer| -> Result<ImageCapabilities, ImageError> {
                    let capabilities = offer.served.verb.image().cloned().ok_or_else(|| {
                        ImageError::InvalidRequest("it does not draw images".to_string())
                    })?;
                    admit(&capabilities, offer.served.wire, request)?;
                    Ok(capabilities)
                },
            )
            .map_err(|refusal| refusal.to_string())?;
        let timeout = timeout.min(IMAGE_TIMEOUT);
        let result = match self.drawer(project_id, &offer)? {
            Drawer::Http(route) => image(
                self.models_runtime.images.as_ref(),
                image_call(&route, &offer, &capabilities, request, timeout),
            ),
            Drawer::Codex(transport) => {
                let route = ImageRoute::Codex(CodexImageRoute::chatgpt(None));
                image(
                    &transport,
                    image_call(&route, &offer, &capabilities, request, timeout),
                )
            }
        };
        result
            .map(|result| (result, offer))
            .map_err(|error| error.to_string())
    }

    fn drawer(&self, project_id: Option<&str>, offer: &SelectedOffer) -> Result<Drawer, String> {
        let provider = offer.provider.as_str();
        let unavailable = |why: String| format!("{provider} {why}");
        match offer.served.wire {
            Wire::OpenRouterImages => {
                let api_key = crate::backends::openrouter::openrouter_api_key(
                    self,
                    crate::credentials::CredentialAccess::PromptAllowed,
                )
                .map_err(unavailable)?
                .ok_or_else(|| unavailable("needs an OpenRouter API key to draw".into()))?;
                Ok(Drawer::Http(cairn_models::image::openrouter::endpoint(
                    api_key.expose(),
                    &cairn_models::openrouter::Attribution::cairn(),
                )))
            }
            Wire::OpenAiImages => {
                let account_id = catalog::custom_account_id(provider).ok_or_else(|| {
                    unavailable(
                        "serves OpenAI Images, which only a custom provider reaches in this build"
                            .into(),
                    )
                })?;
                let config = crate::backends::custom::CustomProviderConfig::resolve(
                    self, account_id, project_id,
                )
                .map_err(unavailable)?;
                config.image_route().map(Drawer::Http)
            }
            Wire::CodexAppServer => {
                crate::backends::codex::codex_image_transport(self, project_id, &offer.model)
                    .map(Drawer::Codex)
                    .map_err(unavailable)
            }
            wire => Err(unavailable(format!("has no image route over {wire}"))),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use crate::credentials::{CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth};

    use crate::orchestrator::models::ModelRuntime;
    use crate::orchestrator::Orchestrator;
    use base64::Engine;
    use cairn_models::image_wire::ImageWireError;

    use cairn_models::interface::image::{ImageBody, ImagePost, ImageReply, ImageTransport};

    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

    pub const PNG: &[u8] = b"\x89PNG\r\n\x1a\nlighthouse";

    #[derive(Default)]
    pub struct Studio {
        pub posts: Mutex<Vec<(String, Value)>>,
    }

    impl ImageTransport for Studio {
        fn post(&self, post: ImagePost<'_>) -> Result<ImageReply, ImageWireError> {
            let ImageBody::OpenAiGenerations(body) = post.body else {
                panic!("expected a generation, got {:?}", post.body);
            };
            self.posts
                .lock()
                .unwrap()
                .push((post.route.backend_key().to_string(), body));
            let b64 = base64::engine::general_purpose::STANDARD.encode(PNG);
            Ok(ImageReply::OpenAi(
                serde_json::from_value(json!({"data": [{"b64_json": b64}]})).unwrap(),
            ))
        }
    }

    impl Studio {
        pub fn count(&self) -> usize {
            self.posts.lock().unwrap().len()
        }
    }

    pub async fn workspace() -> (Orchestrator, Arc<Studio>, String) {
        let mut orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let studio = Arc::new(Studio::default());
        orch.models_runtime = ModelRuntime {
            images: studio.clone(),
            ..orch.models_runtime.clone()
        };
        let account = orch
            .add_custom_provider(
                "Studio".into(),
                ProviderAuth::custom_endpoint(
                    "http://127.0.0.1:1/v1",
                    CustomProtocol::OpenAiImages,
                    Some("sk-studio"),
                    &[],
                    CustomModelPolicy::Explicit {
                        ids: vec!["gpt-image-1".into()],
                    },
                    CustomSampling::default(),
                    1,
                )
                .unwrap(),
                None,
            )
            .unwrap();
        let key = cairn_models::types::catalog::custom_key(&account.id);
        refresh(&orch, &key).await;
        (orch, studio, key)
    }

    // WHY: discovery posts with a blocking HTTP client, which may not be dropped on an
    // async thread.
    pub async fn refresh(orch: &Orchestrator, key: &str) {
        let orch = orch.clone();
        let key = key.to_string();
        tokio::task::spawn_blocking(move || {
            orch.refresh_provider_model_catalog_blocking(&key);
        })
        .await
        .unwrap();
    }
}
