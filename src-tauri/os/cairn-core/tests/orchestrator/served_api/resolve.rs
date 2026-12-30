use crate::served_api::listing::lab_served;
use cairn_core::internal::orchestrator::served_api::resolve::*;
use cairn_core::internal::orchestrator::served_api::LOCAL_PROVIDER;
use cairn_inference::served::ServedModel;
use cairn_models::interface::relay::RelayDoor;
use cairn_models::interface::Catalog;
use cairn_models::interface::CatalogProvider;
use cairn_models::types::catalog::{
    claude_models, descriptor, DiscoveredModel, Modalities, Modality, ProviderModelCatalog,
    ServedVerb, Verb, Wire,
};
use cairn_models::types::decision::MeasuredBy;

fn discovered(id: &str, slug: Option<&str>, embed: bool) -> DiscoveredModel {
    let mut model = claude_models().remove(0);
    model.id = id.into();
    model.model = id.into();
    model.display_name = id.into();
    model.canonical_slug = slug.map(str::to_string);
    model.serves = embed.then(|| {
        vec![ServedVerb {
            verb: Verb::Embed(
                cairn_models::types::embedding::EmbeddingCapabilities::cairn_gateway(),
            ),
            wire: Wire::OpenAiEmbeddings,
        }]
    });
    model.modalities = Some(Modalities {
        input: vec![Modality::Text],
        output: vec![if embed {
            Modality::Embeddings
        } else {
            Modality::Text
        }],
    });
    model
}

fn provider(key: &str, models: Vec<DiscoveredModel>) -> CatalogProvider {
    CatalogProvider {
        descriptor: descriptor(key).expect("shipped").clone(),
        installed: true,
        models: Some(ProviderModelCatalog {
            backend: key.into(),
            models,
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        }),
        serves: ServedVerb::conversation(Wire::OpenAiChatCompletions),
        unable: Vec::new(),
        discovery: None,
        alias_resolutions: Vec::new(),
    }
}

const DSV4_SLUG: &str = "deepseek/deepseek-v4-flash-vision-exp";
const DSV4: &str = "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp";
const QWEN_EMBED: &str = "qwen/qwen3-embedding-4b";

fn lab() -> Catalog {
    let openrouter = provider(
        "openrouter",
        vec![
            discovered(
                DSV4_SLUG,
                Some("deepseek/deepseek-v4-flash-vision-exp-20261001"),
                false,
            ),
            discovered("anthropic/claude-sonnet-4.5", None, false),
        ],
    );
    Catalog {
        providers: vec![
            provider(
                LOCAL_PROVIDER,
                vec![
                    discovered(DSV4, Some(DSV4_SLUG), false),
                    discovered(QWEN_EMBED, Some(QWEN_EMBED), true),
                ],
            ),
            openrouter,
        ],
    }
}

fn chat(name: &str, remote: bool) -> Result<Resolved, ServedRefusal> {
    resolve(
        name,
        RelayDoor::ChatCompletions,
        &lab_served(),
        &lab(),
        |_| remote,
    )
}

#[test]
fn a_local_model_answers_to_its_real_name_and_beats_remote() {
    for remote in [false, true] {
        let resolved = chat(DSV4, remote).unwrap();
        assert_eq!(resolved.asked, DSV4);
        assert_eq!(resolved.offer.provider, LOCAL_PROVIDER);
        assert_eq!(resolved.offer.model, DSV4);
        let by_slug = chat(DSV4_SLUG, remote).unwrap();
        assert_eq!(by_slug.offer.provider, LOCAL_PROVIDER);
    }
}

#[test]
fn a_served_name_is_refused_and_a_real_name_matches_in_any_case() {
    for name in [
        "deepseek-v4-flash-vision-exp",
        "inference/deepseek-v4-flash-vision-exp",
        "DeepSeek-V4-Flash-Vision-Exp",
    ] {
        assert_eq!(
            chat(name, true),
            Err(ServedRefusal::Renamed {
                asked: name.into(),
                real: DSV4.into()
            }),
            "{name}"
        );
    }
    let lower = chat(&DSV4.to_ascii_lowercase(), false).unwrap();
    assert_eq!(lower.offer.model, DSV4);
    let qualified = chat(&format!("inference/{DSV4}"), false).unwrap();
    assert_eq!(qualified.offer.provider, LOCAL_PROVIDER);
}

#[test]
fn an_alias_is_refused_naming_the_real_model() {
    for alias in ["dsv4-flash", "big", "vision"] {
        assert_eq!(
            chat(alias, true),
            Err(ServedRefusal::Renamed {
                asked: alias.into(),
                real: DSV4.into()
            }),
            "{alias}"
        );
    }
    assert_eq!(
        resolve(
            "embed",
            RelayDoor::Embeddings,
            &lab_served(),
            &lab(),
            |_| true
        ),
        Err(ServedRefusal::Renamed {
            asked: "embed".into(),
            real: "qwen/qwen3-embedding-4b".into()
        })
    );
    assert_eq!(
        chat("qwen36", true),
        Err(ServedRefusal::Renamed {
            asked: "qwen36".into(),
            real: "qwen/qwen3.6-35b-a3b".into()
        })
    );
}

#[test]
fn a_tier_name_is_not_a_model_name() {
    let served: Vec<ServedModel> = Vec::new();
    let catalog = lab();
    assert_eq!(
        resolve(
            "openrouter/big",
            RelayDoor::ChatCompletions,
            &served,
            &catalog,
            |_| true
        ),
        Err(ServedRefusal::NotFound {
            model: "openrouter/big".into()
        })
    );
}

fn two_remote_providers(embed_second: bool) -> Catalog {
    Catalog {
        providers: vec![
            provider(
                "openrouter",
                vec![discovered("anthropic/claude-opus-4.6", None, false)],
            ),
            provider(
                "opencode-go",
                vec![discovered(
                    "claude-opus-4-6",
                    Some("anthropic/claude-opus-4.6"),
                    embed_second,
                )],
            ),
        ],
    }
}

#[test]
fn granted_remote_providers_are_ambiguous_only_after_grants() {
    let catalog = two_remote_providers(false);
    let resolve_remote = |may_use: fn(&str) -> bool| {
        resolve_relaying(
            "claude-opus-4.6",
            RelayDoor::ChatCompletions,
            &[],
            &catalog,
            may_use,
            |_| true,
        )
    };
    assert_eq!(
            resolve_remote(|_| true),
            Err(ServedRefusal::Ambiguous {
                message: "'claude-opus-4.6' is offered by opencode-go (opencode-go/claude-opus-4-6) and openrouter (openrouter/anthropic/claude-opus-4.6): name one.".into(),
            })
        );
    for allowed in ["openrouter", "opencode-go"] {
        let resolved = resolve_relaying(
            "claude-opus-4.6",
            RelayDoor::ChatCompletions,
            &[],
            &catalog,
            |provider| provider == allowed,
            |_| true,
        )
        .unwrap();
        assert_eq!(resolved.offer.provider, allowed);
    }
    assert_eq!(
        resolve_remote(|_| false),
        Err(ServedRefusal::RemoteNotGranted {
            model: "claude-opus-4.6".into(),
            provider: "openrouter".into(),
        })
    );
    assert_eq!(
        resolve(
            "claude-opus-4.6",
            RelayDoor::ChatCompletions,
            &[],
            &catalog,
            |_| true
        )
        .unwrap()
        .offer
        .provider,
        "openrouter"
    );
}

#[test]
fn remote_admission_precedes_grants_and_ambiguity() {
    let catalog = two_remote_providers(true);
    let resolved = resolve_relaying(
        "claude-opus-4.6",
        RelayDoor::ChatCompletions,
        &[],
        &catalog,
        |_| true,
        |_| true,
    )
    .unwrap();
    assert_eq!(resolved.offer.provider, "openrouter");
    assert_eq!(
        resolve_relaying(
            "claude-opus-4.6",
            RelayDoor::ChatCompletions,
            &[],
            &catalog,
            |provider| provider == "opencode-go",
            |_| true,
        ),
        Err(ServedRefusal::RemoteNotGranted {
            model: "claude-opus-4.6".into(),
            provider: "openrouter".into(),
        })
    );
    assert!(matches!(
        resolve_relaying(
            "claude-opus-4.6",
            RelayDoor::Embeddings,
            &[],
            &two_remote_providers(false),
            |_| panic!("grants must not be checked for an unserved verb"),
            |_| true,
        ),
        Err(ServedRefusal::Unserved { .. })
    ));
}

#[test]
fn a_remote_only_model_needs_the_grant() {
    assert_eq!(
        chat("anthropic/claude-sonnet-4.5", false),
        Err(ServedRefusal::RemoteNotGranted {
            model: "anthropic/claude-sonnet-4.5".into(),
            provider: "openrouter".into(),
        })
    );
    assert_eq!(
        chat("anthropic/claude-sonnet-4.5", true)
            .unwrap()
            .offer
            .provider,
        "openrouter"
    );
}

#[test]
fn the_provider_qualifier_pins_a_remote_offer() {
    let pinned = format!("openrouter/{DSV4_SLUG}");
    assert_eq!(chat(&pinned, true).unwrap().offer.provider, "openrouter");
    assert!(matches!(
        chat(&pinned, false),
        Err(ServedRefusal::RemoteNotGranted { .. })
    ));
}

#[test]
fn admission_refuses_a_door_whose_verb_the_model_does_not_serve() {
    let embedder = resolve(
        "qwen/qwen3-embedding-4b",
        RelayDoor::Embeddings,
        &lab_served(),
        &lab(),
        |_| false,
    )
    .unwrap();
    assert_eq!(embedder.offer.model, QWEN_EMBED);
    assert!(matches!(
        chat("qwen/qwen3-embedding-4b", true),
        Err(ServedRefusal::Unserved { .. })
    ));
    assert!(matches!(
        resolve(DSV4, RelayDoor::Embeddings, &lab_served(), &lab(), |_| true),
        Err(ServedRefusal::Unserved { .. })
    ));
}

fn deciding(id: &str, wire: Wire, measured_by: MeasuredBy) -> DiscoveredModel {
    let mut model = discovered(id, None, false);
    model.serves = Some(vec![ServedVerb {
        verb: Verb::Decide(cairn_models::types::decision::DecideCapabilities::measured(
            measured_by,
        )),
        wire,
    }]);
    model
}

#[test]
fn system_one_reaches_only_local_deployments_that_decide_over_it() {
    const JEV: &str = "openjev/OpenJev-1.1";
    const QWEN: &str = "Qwen/Qwen3-8B";
    const REMOTE_JEV: &str = "typesafe/jev-1.1";
    let catalog = Catalog {
        providers: vec![
            provider(
                LOCAL_PROVIDER,
                vec![
                    deciding(JEV, Wire::SystemOne, MeasuredBy::Native),
                    deciding(QWEN, Wire::OpenAiChatCompletions, MeasuredBy::Logprobs),
                ],
            ),
            provider(
                "openrouter",
                vec![deciding(REMOTE_JEV, Wire::SystemOne, MeasuredBy::Native)],
            ),
        ],
    };
    let decide = |name: &str| resolve(name, RelayDoor::SystemOne, &[], &catalog, |_| true);

    let jev = decide(&format!("inference/{JEV}")).unwrap();
    assert_eq!(jev.offer.provider, LOCAL_PROVIDER);
    assert_eq!(jev.offer.served.wire, Wire::SystemOne);
    assert_eq!(decide(JEV).unwrap().offer.model, JEV);

    match decide(QWEN) {
        Err(ServedRefusal::Unserved { detail, .. }) => assert!(
            detail.contains("answers decide over openai-chat, not systemone"),
            "{detail}"
        ),
        other => panic!("a logprobs decider must not take a System One body: {other:?}"),
    }
    assert_eq!(
        decide(REMOTE_JEV),
        Err(ServedRefusal::NotFound {
            model: REMOTE_JEV.into()
        })
    );
    assert!(matches!(
        resolve(JEV, RelayDoor::ChatCompletions, &[], &catalog, |_| true),
        Err(ServedRefusal::Unserved { .. })
    ));
}

#[test]
fn an_unknown_name_is_not_found() {
    assert_eq!(
        chat("nothing/here", true),
        Err(ServedRefusal::NotFound {
            model: "nothing/here".into()
        })
    );
}

#[test]
fn a_granted_provider_awaiting_discovery_is_not_a_missing_model() {
    let mut openrouter = provider("openrouter", Vec::new());
    let entry = openrouter.models.as_mut().unwrap();
    entry.refreshed_at = None;
    entry.error = Some("internal detail".into());
    let catalog = Catalog {
        providers: vec![openrouter],
    };
    let asked = "openrouter/anthropic/claude-haiku-5.5";
    let ask = |granted: bool| {
        resolve_relaying(
            asked,
            RelayDoor::ChatCompletions,
            &[],
            &catalog,
            |_| granted,
            |_| true,
        )
    };
    assert_eq!(
        ask(true),
        Err(ServedRefusal::Undiscovered {
            model: asked.into(),
            provider: "openrouter".into()
        })
    );
    assert_eq!(
        ask(false),
        Err(ServedRefusal::NotFound {
            model: asked.into()
        })
    );
}
