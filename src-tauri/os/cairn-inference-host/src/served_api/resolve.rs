use cairn_inference::served::ServedModel;
use cairn_models::interface::relay::RelayDoor;
use cairn_models::interface::{ambiguous, Catalog, CatalogOffer, SelectedOffer};

use cairn_core::internal::orchestrator::served_api::{door_relays_to, LOCAL_PROVIDER};

const RETIRED_NAMES: &[(&str, &str)] = &[
    ("big", "deepseek/deepseek-v4-flash-vision-exp"),
    ("vision", "deepseek/deepseek-v4-flash-vision-exp"),
    ("dsv4-flash", "deepseek/deepseek-v4-flash-vision-exp"),
    ("fast", "qwen/qwen3.6-35b-a3b"),
    ("qwen36", "qwen/qwen3.6-35b-a3b"),
    ("embed", "qwen/qwen3-embedding-4b"),
];

#[derive(Debug, Clone, PartialEq)]
pub struct Resolved {
    pub asked: String,
    pub model: String,
    pub offer: SelectedOffer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServedRefusal {
    NotFound { model: String },
    Undiscovered { model: String, provider: String },
    Renamed { asked: String, real: String },
    Unserved { model: String, detail: String },
    RemoteNotGranted { model: String, provider: String },
    Ambiguous { message: String },
}

fn unqualified(asked: &str) -> &str {
    asked
        .strip_prefix(LOCAL_PROVIDER)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(asked)
}

fn by_real_name<'a>(asked: &str, served: &'a [ServedModel]) -> Option<&'a ServedModel> {
    let asked = unqualified(asked);
    served
        .iter()
        .find(|model| model.id.eq_ignore_ascii_case(asked))
}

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

fn undiscovered(
    asked: &str,
    door: RelayDoor,
    catalog: &Catalog,
    may_use: impl Fn(&str) -> bool,
    relays: impl Fn(&str) -> bool,
) -> Option<String> {
    let mut usable = catalog.installed().filter(|provider| {
        let key = provider.descriptor.key.as_ref();
        (key == LOCAL_PROVIDER || may_use(key))
            && relays(key)
            && provider.awaits_discovery(door.verb())
    });
    let named = usable.find(|provider| {
        let key = provider.descriptor.key.as_ref();
        match asked.split_once('/') {
            Some((qualifier, _)) if catalog.provider(qualifier).is_some() => qualifier == key,
            _ => provider.discovery.is_some(),
        }
    })?;
    Some(named.descriptor.key.to_string())
}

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

#[doc(hidden)]
pub fn resolve_relaying(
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
        return Err(
            match undiscovered(&asked, door, catalog, &may_use, &relays) {
                Some(provider) => ServedRefusal::Undiscovered {
                    model: asked,
                    provider,
                },
                None => ServedRefusal::NotFound { model: asked },
            },
        );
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
