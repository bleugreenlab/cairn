use std::path::Path;
use std::time::Duration;

use cairn_packs::provider::http;
use cairn_packs::provider::{CredentialKind, PackProvider, Slot};
use cairn_packs::provider_options::{self, Choice, ProviderOption};
use cairn_packs::server_config::NotReady;

use super::{Active, LIBRARY_LOCATION};

pub const LIST_DEADLINE: Duration = Duration::from_secs(10);

// WHY: The desktop runner invoke times out at 30 seconds. Leave time for the
// connect response so a slow listing cannot report failure after saving the token.
pub const CONNECT_SETTLE_DEADLINE: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, PartialEq)]
pub enum Settled {
    Stored(Choice),
    Choose(Vec<Choice>),
    None,
    Failed(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Settlement {
    pub slot: Slot,
    pub key: String,
    pub outcome: Settled,
}

pub async fn fetch_choices(
    provider: &PackProvider,
    option: &ProviderOption,
) -> Result<Vec<Choice>, String> {
    request_choices(provider, option).await?.ok_or_else(|| {
        format!(
            "{} is not connected, so its {} choices cannot be listed",
            provider.provider.label, option.label
        )
    })
}

async fn request_choices(
    provider: &PackProvider,
    option: &ProviderOption,
) -> Result<Option<Vec<Choice>>, String> {
    let label = &provider.provider.label;
    let source = option
        .control
        .choice_source()
        .ok_or_else(|| format!("{label}'s option `{}` has no fetched choices", option.key))?;
    let credential = provider
        .credential
        .as_ref()
        .ok_or_else(|| format!("{label} names no credential"))?;
    let Some(token) =
        super::credential_value(&provider.pack, credential, "web provider choices").await?
    else {
        return Ok(None);
    };
    let prepared = http::prepare_choices(source, token.expose());
    let (status, body) =
        tokio::time::timeout(LIST_DEADLINE, list(&provider.pack, credential, &prepared))
            .await
            .map_err(|_| {
                format!(
                    "{label} could not list its {} choices: no answer within {} seconds",
                    option.label,
                    LIST_DEADLINE.as_secs()
                )
            })?
            .map_err(|e| format!("{label} could not list its {} choices: {e}", option.label))?;
    choices_from_response(label, option, status, &body).map(Some)
}

async fn list(
    pack: &str,
    credential: &cairn_packs::provider::CredentialDecl,
    prepared: &http::PreparedRequest,
) -> Result<(u16, String), String> {
    #[cfg(any(test, feature = "test-utils"))]
    if let Ok(stand_in) = test_listing::LISTING.try_with(Clone::clone) {
        return stand_in(prepared.clone()).await;
    }
    let resp = super::send(
        pack,
        credential,
        prepared,
        std::time::Duration::from_secs(15),
    )
    .await
    .map_err(|error| error.to_string())?;
    let status = resp.status().as_u16();
    let body = resp.text().await.map_err(|e| e.to_string())?;
    Ok((status, body))
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod test_listing {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;

    use cairn_packs::provider::http::PreparedRequest;

    #[doc(hidden)]
    pub type Answer = Pin<Box<dyn Future<Output = Result<(u16, String), String>> + Send>>;
    #[doc(hidden)]
    pub type StandIn = Arc<dyn Fn(PreparedRequest) -> Answer + Send + Sync>;

    tokio::task_local! {
        #[doc(hidden)]
        pub static LISTING: StandIn;
    }
}

#[doc(hidden)]
pub fn choices_from_response(
    label: &str,
    option: &ProviderOption,
    status: u16,
    body: &str,
) -> Result<Vec<Choice>, String> {
    let source = option
        .control
        .choice_source()
        .ok_or_else(|| format!("{label}'s option `{}` has no fetched choices", option.key))?;
    if !(200..300).contains(&status) {
        let snippet: String = body.trim().chars().take(200).collect();
        let detail = if snippet.is_empty() {
            String::new()
        } else {
            format!(" — {snippet}")
        };
        return Err(format!(
            "{label} could not list its {} choices: HTTP {status}{detail}",
            option.label
        ));
    }
    http::map_choices(source, body)
        .map_err(|e| format!("{label} returned an unexpected {} list: {e}", option.label))
}

#[doc(hidden)]
pub fn pending(config_dir: &Path, provider: &PackProvider) -> Vec<ProviderOption> {
    let stored = super::load_options(config_dir, provider.provider.slot, &provider.pack);
    provider
        .provider
        .options
        .iter()
        .filter(|option| option.control.choice_source().is_some() && is_blank(&stored, option))
        .cloned()
        .collect()
}

fn is_blank(stored: &super::Options, option: &ProviderOption) -> bool {
    stored
        .get(&option.key)
        .and_then(serde_yaml::Value::as_str)
        .is_none_or(|value| value.trim().is_empty())
}

#[doc(hidden)]
pub fn record(
    config_dir: &Path,
    provider: &PackProvider,
    option: &ProviderOption,
    result: Result<Vec<Choice>, String>,
) -> Settled {
    let pack = &provider.pack;
    let slot = provider.provider.slot;
    let outcome = match result {
        Err(error) => Settled::Failed(error),
        Ok(choices) if choices.is_empty() => Settled::None,
        Ok(mut choices) if choices.len() == 1 => {
            let choice = choices.remove(0);
            let stored = super::load_options(config_dir, slot, pack);
            if !is_blank(&stored, option) {
                return Settled::Choose(vec![choice]);
            }
            let mut next = provider_options::usable_options(&provider.provider.options, &stored);
            next.insert(
                option.key.clone(),
                serde_yaml::Value::String(choice.value.clone()),
            );
            match super::upsert_options(config_dir, slot, pack, &next) {
                Ok(()) => Settled::Stored(choice),
                Err(error) => Settled::Failed(error),
            }
        }
        Ok(choices) => Settled::Choose(choices),
    };
    if let Settled::Failed(error) = &outcome {
        log::warn!(
            "web providers: could not settle `{pack}` {} option `{}`: {error}",
            slot.noun(),
            option.key
        );
    }
    outcome
}

async fn settle_provider(config_dir: &Path, provider: &PackProvider) -> Vec<Settlement> {
    let mut out = Vec::new();
    for option in pending(config_dir, provider) {
        let result = fetch_choices(provider, &option).await;
        out.push(Settlement {
            slot: provider.provider.slot,
            key: option.key.clone(),
            outcome: record(config_dir, provider, &option, result),
        });
    }
    out
}

fn providers_using(config_dir: &Path, pack: &str, credential: &str) -> Vec<PackProvider> {
    Slot::ALL
        .into_iter()
        .filter_map(|slot| {
            super::installed_provider(config_dir, pack, slot)
                .ok()
                .flatten()
        })
        .filter(|provider| provider.provider.credential.as_deref() == Some(credential))
        .collect()
}

pub async fn settle(config_dir: &Path, pack: &str, credential: &str) -> Vec<Settlement> {
    let mut out = Vec::new();
    for provider in providers_using(config_dir, pack, credential) {
        out.extend(settle_provider(config_dir, &provider).await);
    }
    out
}

pub async fn settle_after_connect(config_dir: &Path, pack: &str, credential: &str) {
    if tokio::time::timeout(
        CONNECT_SETTLE_DEADLINE,
        settle(config_dir, pack, credential),
    )
    .await
    .is_err()
    {
        log::warn!(
            "web providers: settling `{pack}/{credential}` took longer than {} seconds; \
             what is left blank fills at first use",
            CONNECT_SETTLE_DEADLINE.as_secs()
        );
    }
}

pub fn still_needs(config_dir: &Path, pack: &str, credential: &str) -> Option<NotReady> {
    providers_using(config_dir, pack, credential)
        .iter()
        .find_map(|provider| super::readiness(config_dir, provider))
}

#[derive(Debug, Clone, PartialEq)]
pub enum Gap {
    Ready,
    Credential(CredentialKind),
    Blank(String),
    Choose {
        option: String,
        choices: Vec<Choice>,
    },
    Unreachable {
        option: String,
    },
    Failed {
        option: String,
        error: String,
    },
}

pub async fn fill_required(config_dir: &Path, active: &mut Active) -> Gap {
    loop {
        let provider = &active.provider;
        let Some(option) =
            provider_options::missing_required(&provider.provider.options, &active.options)
        else {
            return Gap::Ready;
        };
        if option.control.choice_source().is_none() {
            return Gap::Blank(option.label.clone());
        }
        let option = option.clone();
        let result = match request_choices(provider, &option).await {
            Ok(None) => {
                return Gap::Credential(
                    provider
                        .credential
                        .as_ref()
                        .map(|credential| credential.kind.clone())
                        .expect("a fetched choice names a credential"),
                )
            }
            Ok(Some(choices)) => Ok(choices),
            Err(error) => Err(error),
        };
        match record(config_dir, provider, &option, result) {
            Settled::Stored(_) => {
                active.options =
                    super::load_options(config_dir, provider.provider.slot, &provider.pack);
            }
            Settled::Choose(choices) => {
                return Gap::Choose {
                    option: option.label,
                    choices,
                }
            }
            Settled::None => {
                return Gap::Unreachable {
                    option: option.label,
                }
            }
            Settled::Failed(error) => {
                return Gap::Failed {
                    option: option.label,
                    error,
                }
            }
        }
    }
}

const NAMED_CHOICES: usize = 5;

pub fn choice_guidance(label: &str, noun: &str, gap: &Gap) -> Option<Result<String, String>> {
    match gap {
        Gap::Choose { option, choices } => {
            let mut names: Vec<&str> = choices
                .iter()
                .take(NAMED_CHOICES)
                .map(|choice| choice.label.as_str())
                .collect();
            let more = choices.len().saturating_sub(NAMED_CHOICES);
            let more = (more > 0).then(|| format!("{more} more"));
            if let Some(more) = &more {
                names.push(more);
            }
            Some(Ok(format!(
                "{label} {noun} needs its {option}, and the connected login reaches {}: {}. \
                 Choose one in {LIBRARY_LOCATION}.",
                choices.len(),
                names.join(", ")
            )))
        }
        Gap::Unreachable { option } => Some(Ok(format!(
            "The connected {label} login reaches no {option}. Connect a login that does in \
             {LIBRARY_LOCATION}."
        ))),
        Gap::Failed { option, error } => Some(Err(format!(
            "{label} {noun} needs its {option}, and listing the choices failed: {error}"
        ))),
        Gap::Ready | Gap::Credential(_) | Gap::Blank(_) => None,
    }
}
