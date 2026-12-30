use cairn_core::internal::backends::openrouter::models::{
    assemble, decode_decision_models, decode_embedding_models, decode_models,
};
use cairn_models::types::catalog::{DiscoveredModel, Modality, ServedVerb, Verb, VerbKind, Wire};
use cairn_models::types::embedding::EmbeddingWidths;
use cairn_models::types::usage::{BillingUnit, Charge};

const EMBEDDINGS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/backends/openrouter/testdata/embeddings_models.json"
));

const DECISIONS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/backends/openrouter/testdata/decisions_models.json"
));

fn embed_capabilities(
    model: &DiscoveredModel,
) -> &cairn_models::types::embedding::EmbeddingCapabilities {
    model
        .serves
        .as_ref()
        .unwrap()
        .iter()
        .find_map(|served| match &served.verb {
            Verb::Embed(capabilities) if served.wire == Wire::OpenAiEmbeddings => {
                Some(capabilities)
            }
            _ => None,
        })
        .expect("serves embed over the embeddings route")
}

#[test]
fn the_embeddings_listing_merges_into_the_chat_listing_by_id() {
    let chat = decode_models(LIVE).unwrap();
    let chat_count = chat.len();
    let embeddings = decode_embedding_models(EMBEDDINGS).unwrap();
    let (models, error) = assemble(Ok(chat), Ok(embeddings), Ok(Vec::new()), &[]);
    assert_eq!(error, None);
    assert_eq!(models.len(), chat_count + 3);
    let voyage = model(&models, "voyageai/voyage-code-4");
    assert_eq!(voyage.serves.as_ref().unwrap().len(), 1);
    assert_eq!(embed_capabilities(voyage).native_dims, None);

    let small = model(&models, "openai/text-embedding-3-small");
    let capabilities = embed_capabilities(small);
    assert_eq!(capabilities.native_dims, Some(1536));
    assert_eq!(capabilities.widths, EmbeddingWidths::UpTo { min: 1 });
    assert_eq!(capabilities.limits.max_texts, Some(128));
    assert_eq!(capabilities.limits.max_input_tokens, Some(8192));
    assert_eq!(
        small.modalities.as_ref().unwrap().output,
        vec![Modality::Embeddings]
    );
    assert_eq!(
        small
            .pricing
            .as_ref()
            .unwrap()
            .usd_per(Charge::Input, None, BillingUnit::Tokens),
        Some("0.00000002")
    );

    let qwen = embed_capabilities(model(&models, "qwen/qwen3-embedding-4b"));
    assert_eq!(qwen.native_dims, Some(2560));
    assert_eq!(qwen.widths, EmbeddingWidths::NativeOnly);

    let liquid = embed_capabilities(model(&models, "liquid/lfm-2.5-embedding-350m:free"));
    assert_eq!(liquid.native_dims, None);
    assert_eq!(liquid.validate(), Ok(()));

    assert_eq!(
        model(&models, "anthropic/claude-haiku-5.5").serves,
        Some(ServedVerb::conversation(Wire::OpenAiChatCompletions))
    );
}

#[test]
fn a_failed_embeddings_listing_keeps_fresh_chat_models_and_the_last_embedding_offers() {
    let previous = previous_catalog();
    let chat = decode_models(LIVE).unwrap();
    let (models, error) = assemble(
        Ok(chat),
        Err(cairn_models::discovery::DiscoveryFailure::transient(
            "HTTP 503",
        )),
        decode_decision_models(DECISIONS)
            .map_err(cairn_models::discovery::DiscoveryFailure::settled),
        &previous,
    );
    assert_eq!(
        error.as_ref().map(|error| error.message.as_str()),
        Some(
            "embedding models unavailable: HTTP 503; the last listing's embedding models are kept"
        )
    );
    assert_eq!(models.len(), previous.len());
    assert_eq!(
        embed_capabilities(model(&models, "qwen/qwen3-embedding-4b")).native_dims,
        Some(2560)
    );
    let voyage = model(&models, "voyageai/voyage-code-4");
    assert_eq!(voyage.serves.as_ref().unwrap().len(), 1);
    embed_capabilities(voyage);
    assert_eq!(
        model(&models, "anthropic/claude-haiku-5.5").serves,
        Some(ServedVerb::conversation(Wire::OpenAiChatCompletions))
    );
}

#[test]
fn a_failed_chat_listing_answers_nothing_so_the_last_catalog_stands() {
    let (models, error) = assemble(
        Err(cairn_models::discovery::DiscoveryFailure::transient(
            "chat down",
        )),
        decode_embedding_models(EMBEDDINGS)
            .map_err(cairn_models::discovery::DiscoveryFailure::settled),
        decode_decision_models(DECISIONS)
            .map_err(cairn_models::discovery::DiscoveryFailure::settled),
        &previous_catalog(),
    );
    assert!(models.is_empty());
    assert_eq!(
        error.as_ref().map(|error| error.message.as_str()),
        Some("chat down")
    );
}

fn previous_catalog() -> Vec<DiscoveredModel> {
    let (models, error) = assemble(
        decode_models(LIVE).map_err(cairn_models::discovery::DiscoveryFailure::settled),
        decode_embedding_models(EMBEDDINGS)
            .map_err(cairn_models::discovery::DiscoveryFailure::settled),
        decode_decision_models(DECISIONS)
            .map_err(cairn_models::discovery::DiscoveryFailure::settled),
        &[],
    );
    assert_eq!(error, None);
    models
}

fn kinds(models: &[DiscoveredModel], id: &str) -> Vec<(VerbKind, Wire)> {
    model(models, id)
        .serves
        .as_ref()
        .unwrap()
        .iter()
        .map(|served| (served.verb.kind(), served.wire))
        .collect()
}

#[test]
fn the_decisions_listing_serves_decide_over_system_one_at_its_listed_prices() {
    let chat = decode_models(LIVE).unwrap();
    let chat_count = chat.len();
    let (models, error) = assemble(
        Ok(chat),
        Ok(Vec::new()),
        decode_decision_models(DECISIONS)
            .map_err(cairn_models::discovery::DiscoveryFailure::settled),
        &[],
    );
    assert_eq!(error, None);
    assert_eq!(models.len(), chat_count + 5);
    for (id, input) in [
        ("typesafe/jev-1.14", "0.000000042"),
        ("~typesafe/jev-latest", "0.000000042"),
        ("openai/gpt-6-luna-decisions", "0.0000001"),
    ] {
        assert_eq!(
            kinds(&models, id),
            vec![(VerbKind::Decide, Wire::SystemOne)],
            "{id}"
        );
        let found = model(&models, id);
        let pricing = found.pricing.as_ref().unwrap();
        assert_eq!(
            pricing.usd_per(Charge::Input, None, BillingUnit::Tokens),
            Some(input),
            "{id}"
        );
        assert_eq!(
            pricing.usd_per(Charge::Output, None, BillingUnit::Tokens),
            Some("0"),
            "{id}"
        );
        let modalities = found.modalities.as_ref().unwrap();
        assert_eq!(modalities.input, vec![Modality::Text, Modality::Image]);
        assert_eq!(modalities.output, vec![Modality::from("decisions")]);
    }
    assert_eq!(
        model(&models, "typesafe/jev-1.14").display_name,
        "TypeSafe: Jev 1.14"
    );
    assert_eq!(
        kinds(&models, "typesafe/jev-router"),
        vec![
            (VerbKind::Complete, Wire::OpenAiChatCompletions),
            (VerbKind::Session, Wire::OpenAiChatCompletions)
        ]
    );
}

#[test]
fn a_failed_decisions_listing_keeps_fresh_chat_models_and_the_last_decision_offers() {
    let previous = previous_catalog();
    let (models, error) = assemble(
        decode_models(LIVE).map_err(cairn_models::discovery::DiscoveryFailure::settled),
        decode_embedding_models(EMBEDDINGS)
            .map_err(cairn_models::discovery::DiscoveryFailure::settled),
        Err(cairn_models::discovery::DiscoveryFailure::transient(
            "HTTP 502",
        )),
        &previous,
    );
    assert_eq!(
        error.as_ref().map(|error| error.message.as_str()),
        Some("decision models unavailable: HTTP 502; the last listing's decision models are kept")
    );
    assert_eq!(models.len(), previous.len());
    assert_eq!(
        kinds(&models, "typesafe/jev-1.14"),
        vec![(VerbKind::Decide, Wire::SystemOne)]
    );
    let (_, error) = assemble(
        decode_models(LIVE).map_err(cairn_models::discovery::DiscoveryFailure::settled),
        Err(cairn_models::discovery::DiscoveryFailure::transient(
            "HTTP 503",
        )),
        Err(cairn_models::discovery::DiscoveryFailure::transient(
            "HTTP 502",
        )),
        &previous,
    );
    let error = error.unwrap().message;
    assert!(
        error.starts_with("embedding models unavailable: HTTP 503"),
        "{error}"
    );
    assert!(
        error.contains("; decision models unavailable: HTTP 502"),
        "{error}"
    );
}

#[test]
fn only_entries_that_output_decisions_are_declared_decision_models() {
    assert!(decode_decision_models(LIVE).unwrap().is_empty());
}

const LIVE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/backends/openrouter/testdata/models.json"
));

fn model<'a>(models: &'a [DiscoveredModel], id: &str) -> &'a DiscoveredModel {
    models
        .iter()
        .find(|model| model.id == id)
        .unwrap_or_else(|| panic!("{id} is in the fixture"))
}

#[test]
fn the_hugging_face_id_selects_a_pinned_tokenizer_exactly() {
    let models = decode_models(
        r#"{"data":[
                {"id":"z-ai/glm-5.3","hugging_face_id":"zai-org/GLM-5.3"},
                {"id":"minimax/minimax-m3","hugging_face_id":"MiniMaxAI/Minimax-M3"},
                {"id":"z-ai/glm-5-turbo","hugging_face_id":""},
                {"id":"anthropic/claude-sonnet-4.5","hugging_face_id":null},
                {"id":"z-ai/glm-5.3-prime"}
            ]}"#,
    )
    .unwrap();
    let family = |id: &str| {
        model(&models, id)
            .tokenizer
            .as_ref()
            .map(|tokenizer| tokenizer.family.to_string())
    };
    assert_eq!(family("z-ai/glm-5.3").as_deref(), Some("glm-5"));
    assert_eq!(family("minimax/minimax-m3").as_deref(), Some("minimax-m3"));
    assert_eq!(family("z-ai/glm-5-turbo"), None);
    assert_eq!(family("anthropic/claude-sonnet-4.5"), None);
    assert_eq!(family("z-ai/glm-5.3-prime"), None);
}

#[test]
fn decodes_openrouter_catalog_fields() {
    let body = r#"{
          "data": [{
            "id": "anthropic/claude-sonnet-4.5",
            "name": "Claude Sonnet 4.5",
            "description": "coding model",
            "context_length": 200000,
            "canonical_slug": "anthropic/claude-sonnet-4.5",
            "supported_parameters": ["tools", "reasoning"],
            "pricing": { "prompt": "0.000003", "completion": "0.000015", "input_cache_read": "0.0000003" },
            "reasoning": { "supported_efforts": ["low", "medium", "high"], "default_effort": "medium" }
          }]
        }"#;
    let models = decode_models(body).unwrap();
    let model = &models[0];
    assert_eq!(model.id, "anthropic/claude-sonnet-4.5");
    assert_eq!(model.display_name, "Claude Sonnet 4.5");
    assert_eq!(model.context_window, Some(200000));
    assert_eq!(model.default_reasoning_effort.as_deref(), Some("medium"));
    assert_eq!(model.supported_reasoning_efforts.len(), 3);
    assert_eq!(
        model
            .pricing
            .as_ref()
            .unwrap()
            .usd_per(Charge::Input, None, BillingUnit::Tokens),
        Some("0.000003")
    );
    assert!(model.supported_parameters.contains(&"tools".to_string()));
    assert_eq!(model.modalities, None);
    assert_eq!(model.serves, None);
}

#[test]
fn modalities_are_typed_and_an_unknown_one_is_kept_verbatim() {
    let models = decode_models(LIVE).unwrap();
    let haiku = model(&models, "anthropic/claude-haiku-5.5");
    let modalities = haiku.modalities.as_ref().unwrap();
    assert_eq!(
        modalities.input,
        vec![Modality::Text, Modality::Image, Modality::File]
    );
    assert_eq!(modalities.output, vec![Modality::Text]);
    let voyage = model(&models, "voyageai/voyage-code-4");
    assert_eq!(
        voyage.modalities.as_ref().unwrap().output,
        vec![Modality::Embeddings]
    );
}

#[test]
fn a_model_that_gives_text_serves_conversation_over_chat_and_one_that_does_not_serves_nothing() {
    let models = decode_models(LIVE).unwrap();
    let conversation = Some(ServedVerb::conversation(Wire::OpenAiChatCompletions));
    let gemini = model(&models, "google/gemini-3-pro-image");
    assert_eq!(
        gemini.modalities.as_ref().unwrap().output,
        vec![Modality::Image, Modality::Text]
    );
    assert_eq!(gemini.serves, conversation);
    assert_eq!(model(&models, "openai/gpt-audio").serves, conversation);
    for id in [
        "black-forest-labs/flux-3-image-klein",
        "voyageai/voyage-code-4",
    ] {
        let served = model(&models, id).serves.as_ref().unwrap();
        assert!(served.is_empty(), "{id} serves {served:?}");
        assert!(!served.iter().any(|s| s.verb.kind() == VerbKind::Complete));
    }
}

#[test]
fn every_price_key_is_placed_on_its_meter_or_kept_unplaced() {
    let models = decode_models(LIVE).unwrap();
    let gemini = model(&models, "google/gemini-3-pro-image")
        .pricing
        .as_ref()
        .unwrap();
    let tokens = BillingUnit::Tokens;
    let image = Some(&Modality::Image);
    let audio = Some(&Modality::Audio);
    assert_eq!(
        gemini.usd_per(Charge::Input, None, tokens),
        Some("0.000002")
    );
    assert_eq!(
        gemini.usd_per(Charge::Output, None, tokens),
        Some("0.000012")
    );
    assert_eq!(
        gemini.usd_per(Charge::Input, image, tokens),
        Some("0.000002")
    );
    assert_eq!(
        gemini.usd_per(Charge::Output, image, tokens),
        Some("0.00012")
    );
    assert_eq!(
        gemini.usd_per(Charge::Input, audio, tokens),
        Some("0.000002")
    );
    assert_eq!(
        gemini.usd_per(Charge::Reasoning, None, tokens),
        Some("0.000012")
    );
    assert_eq!(
        gemini.usd_per(Charge::CacheRead, None, tokens),
        Some("0.0000002")
    );
    assert_eq!(
        gemini.usd_per(Charge::CacheWrite, None, tokens),
        Some("0.000000375")
    );
    assert_eq!(
        gemini.usd_per(Charge::WebSearch, None, BillingUnit::Requests),
        Some("0.014")
    );
    assert_eq!(
        gemini.unplaced.get("input_audio_cache").map(String::as_str),
        Some("0.0000002")
    );

    let audio_model = model(&models, "openai/gpt-audio").pricing.as_ref().unwrap();
    assert_eq!(
        audio_model.usd_per(Charge::Output, audio, tokens),
        Some("0.000064")
    );

    let flux = model(&models, "black-forest-labs/flux-3-image-klein")
        .pricing
        .as_ref()
        .unwrap();
    assert!(flux.unplaced.contains_key("image_token"));

    let haiku = model(&models, "anthropic/claude-haiku-5.5")
        .pricing
        .as_ref()
        .unwrap();
    assert!(!haiku.unplaced.contains_key("overrides"));
    assert!(haiku.unplaced.contains_key("input_cache_write_1h"));

    let gpt4 = model(&models, "openai/gpt-4").pricing.as_ref().unwrap();
    assert_eq!(
        gpt4.usd_per(Charge::Request, None, BillingUnit::Requests),
        Some("0")
    );
}

const IMAGE_MODELS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../cairn-image-wire/testdata/openrouter/image_models.json"
));
const IMAGE_ENDPOINTS: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../cairn-image-wire/testdata/openrouter/endpoints.json"
));

fn image_models() -> Vec<DiscoveredModel> {
    use cairn_models::image_wire::openrouter::discovery::{
        read_image_models, read_model_endpoints,
    };
    let endpoints: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(IMAGE_ENDPOINTS).unwrap();
    read_image_models(IMAGE_MODELS)
        .unwrap()
        .data
        .iter()
        .map(|listed| {
            let record = read_model_endpoints(&endpoints[&listed.id].to_string()).unwrap();
            cairn_models::image::openrouter::discovered_model(listed, Ok(&record))
        })
        .collect()
}

#[test]
fn a_dual_listed_model_keeps_its_chat_verbs_and_an_image_only_model_serves_image() {
    let mut models = decode_models(LIVE).unwrap();
    let chat_count = models.len();
    let mut images = image_models();
    let mut klein = images
        .iter()
        .find(|model| model.id == "black-forest-labs/flux.2-klein-4b")
        .unwrap()
        .clone();
    klein.id = "black-forest-labs/flux-3-image-klein".into();
    klein.model = klein.id.clone();
    images.push(klein);
    let image_only = images
        .iter()
        .filter(|image| !models.iter().any(|model| model.id == image.id))
        .count();
    cairn_core::internal::backends::openrouter::models::merge_image_models(&mut models, images);
    assert_eq!(models.len(), chat_count + image_only);

    let kinds = |id: &str| -> Vec<VerbKind> {
        model(&models, id)
            .serves
            .as_ref()
            .unwrap()
            .iter()
            .map(|served| served.verb.kind())
            .collect()
    };
    assert_eq!(
        kinds("google/gemini-3-pro-image"),
        vec![VerbKind::Complete, VerbKind::Session, VerbKind::Image]
    );
    let gemini = model(&models, "google/gemini-3-pro-image");
    let image_verb = gemini.serves.as_ref().unwrap().last().unwrap();
    assert_eq!(image_verb.wire, Wire::OpenRouterImages);
    assert_eq!(
        gemini.pricing.as_ref().unwrap().usd_per(
            Charge::Output,
            Some(&Modality::Image),
            BillingUnit::Tokens
        ),
        Some("0.00012")
    );
    assert_eq!(
        kinds("black-forest-labs/flux-3-image-klein"),
        vec![VerbKind::Image]
    );
    assert_eq!(kinds("black-forest-labs/flux.2-pro"), vec![VerbKind::Image]);
    assert!(kinds("voyageai/voyage-code-4").is_empty());
}
