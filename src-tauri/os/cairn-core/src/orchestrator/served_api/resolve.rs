//! Which offer serves the model an outside client named.
//!
//! Models go by their real names (tenet 1336). A local model's real name is
//! the model its engine loads (`deepseek-ai/DeepSeek-V4-Flash-Vision-Exp`); a
//! remote one's is the provider's id (`anthropic/claude-sonnet-4.5`). Names
//! resolve through the catalog's tiers: `provider/native-id`, provider spelling
//! (native id or reported slug), then canonical id. Local deployments win;
//! remote offers must serve the verb and pass the client's grants before
//! ambiguity is judged. A tier is never a model name. Any other name for a local model (its
//! engine's served name, one bgllm answered to) is refused with a 404 that
//! names the real model, so a client still sending it fails visibly rather
//! than silently.
//!
//! Pure: the catalog, what Cairn's deployments serve, and what the client may
//! use are all handed in.

use cairn_inference::served::ServedModel;
use cairn_models::interface::relay::RelayDoor;
use cairn_models::interface::{ambiguous, Catalog, CatalogOffer, SelectedOffer};

use super::{door_relays_to, LOCAL_PROVIDER};

/// The names bgllm answered to and the upstream slug each stood for
/// (`deploy/bgllm.toml`). Kept only so a client still sending one is told the
/// real name; this table goes when bgllm's clients have moved.
const RETIRED_NAMES: &[(&str, &str)] = &[
    ("big", "deepseek/deepseek-v4-flash-vision-exp"),
    ("vision", "deepseek/deepseek-v4-flash-vision-exp"),
    ("dsv4-flash", "deepseek/deepseek-v4-flash-vision-exp"),
    ("fast", "qwen/qwen3.6-35b-a3b"),
    ("qwen36", "qwen/qwen3.6-35b-a3b"),
    ("embed", "qwen/qwen3-embedding-4b"),
];

/// The offer a request goes to, and the names it was reached by.
#[derive(Debug, Clone, PartialEq)]
pub struct Resolved {
    /// The name the client sent.
    pub asked: String,
    /// The model's name as the catalog knows it.
    pub model: String,
    pub offer: SelectedOffer,
}

/// Why a name reached no offer the client may use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServedRefusal {
    /// Nothing serves the name.
    NotFound { model: String },
    /// The name is an alias; `real` is the model's real name.
    Renamed { asked: String, real: String },
    /// Something serves the name, but not for this door's verb.
    Unserved { model: String, detail: String },
    /// Only a remote provider serves it, and the client holds no grant for
    /// that provider.
    RemoteNotGranted { model: String, provider: String },
    /// More than one granted remote provider serves the name. `message` is
    /// the catalog's refusal, naming each provider's qualified offers.
    Ambiguous { message: String },
}

/// `asked` without an `inference/` qualifier, which names Cairn's own
/// deployments.
fn unqualified(asked: &str) -> &str {
    asked
        .strip_prefix(LOCAL_PROVIDER)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(asked)
}

/// The deployment whose real name `asked` is, compared case-insensitively.
fn by_real_name<'a>(asked: &str, served: &'a [ServedModel]) -> Option<&'a ServedModel> {
    let asked = unqualified(asked);
    served
        .iter()
        .find(|model| model.id.eq_ignore_ascii_case(asked))
}

/// The real name another name stands for, when `asked` is one: an engine's
/// served name (a name for the engine, not the model; a model deployed in
/// several places has one per deployment), or a name bgllm answered to.
fn renamed(asked: &str, served: &[ServedModel]) -> Option<String> {
    if by_real_name(asked, served).is_some() {
        return None;
    }
    let bare = unqualified(asked);
    if let Some(model) = served.iter().find(|model| {
        model
            .deployments
            .iter()
            .any(|deployment| deployment.served_name.eq_ignore_ascii_case(bare))
    }) {
        return Some(model.id.clone());
    }
    let (_, slug) = RETIRED_NAMES
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(bare))?;
    Some(
        served
            .iter()
            .find(|model| model.upstream_id() == Some(*slug))
            .map(|model| model.id.clone())
            .unwrap_or_else(|| slug.to_string()),
    )
}

/// Resolve `name` for `door`.
///
/// A deployment's real name reaches that deployment; any other name goes to
/// the catalog's name tiers ([`Catalog::offers_named`]). Of the offers that
/// serve the door's verb, Cairn's own inference deployment wins whenever there
/// is one: it is never passed over for a remote provider, even unloaded, since
/// asking is what loads it. Otherwise remote offers are admitted by verb and
/// filtered by `may_use`; multiple remaining providers are refused as ambiguous.
pub fn resolve(
    name: &str,
    door: RelayDoor,
    served: &[ServedModel],
    catalog: &Catalog,
    may_use: impl Fn(&str) -> bool,
) -> Result<Resolved, ServedRefusal> {
    resolve_relaying(name, door, served, catalog, may_use, |provider| {
        door_relays_to(door, provider)
    })
}

fn resolve_relaying(
    name: &str,
    door: RelayDoor,
    served: &[ServedModel],
    catalog: &Catalog,
    may_use: impl Fn(&str) -> bool,
    relays: impl Fn(&str) -> bool,
) -> Result<Resolved, ServedRefusal> {
    let asked = name.trim().to_string();
    if let Some(real) = renamed(&asked, served) {
        return Err(ServedRefusal::Renamed { asked, real });
    }
    let model = by_real_name(&asked, served)
        .map(|model| model.id.clone())
        .unwrap_or_else(|| asked.clone());
    let offers: Vec<CatalogOffer> = catalog
        .offers_named(&model)
        .into_iter()
        .filter(|offer| relays(&offer.provider))
        .collect();
    if offers.is_empty() {
        return Err(ServedRefusal::NotFound { model: asked });
    }
    let verb = door.verb();
    let mut refusals = Vec::new();
    let mut admitted = |offer: &CatalogOffer| -> Option<SelectedOffer> {
        let provider = catalog.provider(&offer.provider)?;
        match provider.admit(&offer.model, verb) {
            Ok(served) if !door.answered_over(served.wire) => {
                refusals.push(format!(
                    "'{}' on {} answers {} over {}, not {}",
                    offer.model,
                    offer.provider,
                    verb.as_str(),
                    served.wire.as_str(),
                    door.wire().as_str()
                ));
                None
            }
            Ok(served) => Some(SelectedOffer {
                provider: offer.provider.clone(),
                model: offer.model.clone(),
                served,
            }),
            Err(refusal) => {
                refusals.push(
                    refusal
                        .detail
                        .unwrap_or_else(|| format!("'{}' on {}", offer.model, offer.provider)),
                );
                None
            }
        }
    };
    let resolved = |offer: SelectedOffer| Resolved {
        asked: asked.clone(),
        model: model.clone(),
        offer,
    };

    let (local, remote): (Vec<&CatalogOffer>, Vec<&CatalogOffer>) = offers
        .iter()
        .partition(|offer| offer.provider == LOCAL_PROVIDER);
    if !local.is_empty() {
        return local
            .into_iter()
            .find_map(&mut admitted)
            .map(resolved)
            .ok_or_else(|| ServedRefusal::Unserved {
                model: asked.clone(),
                detail: refusals.join("; "),
            });
    }
    let serving: Vec<SelectedOffer> = remote.into_iter().filter_map(&mut admitted).collect();
    let Some(first) = serving.first() else {
        return Err(ServedRefusal::Unserved {
            model: asked,
            detail: refusals.join("; "),
        });
    };
    let first_provider = first.provider.clone();
    let granted: Vec<SelectedOffer> = serving
        .into_iter()
        .filter(|offer| may_use(&offer.provider))
        .collect();
    let Some(first) = granted.first() else {
        return Err(ServedRefusal::RemoteNotGranted {
            model: asked,
            provider: first_provider,
        });
    };
    if let Some(refusal) = ambiguous(verb, &asked, &granted) {
        return Err(ServedRefusal::Ambiguous {
            message: refusal.to_string(),
        });
    }
    Ok(resolved(first.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::served_api::listing::tests::lab_served;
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
            alias_resolutions: Vec::new(),
        }
    }

    const DSV4_SLUG: &str = "deepseek/deepseek-v4-flash-vision-exp";
    const DSV4: &str = "deepseek-ai/DeepSeek-V4-Flash-Vision-Exp";
    const QWEN_EMBED: &str = "qwen/qwen3-embedding-4b";

    /// The lab as the catalog sees it: DeepSeek on the Sparks and the halo
    /// embedder under their real names, and OpenRouter serving the same
    /// DeepSeek under a dated canonical slug plus a model only it has.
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
            // The upstream spelling reaches the same offers, local first.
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
        // A retired name whose model Cairn does not run names its slug.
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
        // Production currently relays only one remote provider. Exercise the
        // same resolver with both admitted at that boundary.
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
        // The real served boundary must not expand when the catalog does.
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
        // A remote decision offer is not relayed, even to a granted client.
        assert_eq!(
            decide(REMOTE_JEV),
            Err(ServedRefusal::NotFound {
                model: REMOTE_JEV.into()
            })
        );
        // A decide-only model is not a chat model.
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
}
