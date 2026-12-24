use crate::config::{credential_witness, secrets, settings};
use crate::orchestrator::Orchestrator;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const PROVIDERS: [&str; 4] = ["app", "imessage", "telegram", "discord"];
const TOKENS: [(&str, &str, &str); 2] = [
    ("telegram", "channel/telegram", "telegramToken"),
    ("discord", "channel/discord", "discordToken"),
];

fn token_info(provider: &str) -> Result<(&'static str, &'static str), String> {
    TOKENS
        .iter()
        .find_map(|(name, server, slot)| (*name == provider).then_some((*server, *slot)))
        .ok_or_else(|| "Only Telegram and Discord have channel tokens".into())
}

fn snapshot(config_dir: &std::path::Path) -> Result<(Value, String), String> {
    let settings = settings::load_settings_snapshot(config_dir)
        .map_err(|_| "Could not read channel settings")?;
    let mut value = serde_json::to_value(settings.channels)
        .map_err(|_| "Could not project channel settings")?;
    value
        .as_object_mut()
        .expect("channels serialize as an object")
        .remove("defaultProject");
    let mut generations = BTreeMap::new();
    for (provider, server, _) in TOKENS {
        let generation = || match secrets::static_witness(server) {
            secrets::StaticWitness::Absent => Ok(None),
            secrets::StaticWitness::Stable(generation) => Ok(Some(generation)),
            _ => Err(format!(
                "The {provider} token generation is unavailable; reconcile the token in Settings"
            )),
        };
        let before = generation()?;
        let present = crate::security::broker::mcp_secret_is_set(server, "BOT_TOKEN")
            .map_err(|_| format!("Could not read {provider} token presence"))?;
        if before != generation()? {
            return Err(format!(
                "The {provider} token changed while reading channel settings"
            ));
        }
        generations.insert(provider, before);
        value[provider]["tokenPresent"] = json!(present);
    }
    let bytes = serde_json::to_vec(&(&value, generations))
        .map_err(|_| "Could not encode channel baseline")?;
    Ok((value, hex::encode(Sha256::digest(bytes))))
}

pub fn settings_snapshot(orch: &Orchestrator) -> Result<(Value, String), String> {
    settings::with_settings_revision(&orch.config_dir, None, || snapshot(&orch.config_dir))
}

fn safe_text(text: &str) -> Result<(), String> {
    if text.chars().any(|c| c.is_control() || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')) {
        return Err("Channel text cannot contain control or direction-formatting characters".into());
    }
    Ok(())
}

fn safe_value(value: &Value) -> Result<(), String> {
    match value {
        Value::String(s) => safe_text(s),
        Value::Array(values) => values.iter().try_for_each(safe_value),
        Value::Object(values) => values.iter().try_for_each(|(key, value)| {
            safe_text(key)?;
            safe_value(value)
        }),
        _ => Ok(()),
    }
}

pub fn normalize_purpose(purpose: Option<&str>) -> Result<Option<&str>, String> {
    if let Some(purpose) = purpose {
        safe_text(purpose)?;
    }
    Ok(purpose.map(str::trim).filter(|s| !s.is_empty()))
}

fn write_provider_fields(
    document: &mut serde_yaml::Mapping,
    provider: &str,
    fields: &BTreeMap<String, Value>,
) -> Result<(), String> {
    use serde_yaml::{Mapping, Value as Yaml};
    fn mapping<'a>(parent: &'a mut Mapping, key: &str) -> Result<&'a mut Mapping, String> {
        let value = parent.entry(Yaml::from(key)).or_insert(Yaml::Null);
        if value.is_null() {
            *value = Yaml::Mapping(Mapping::new());
        }
        value
            .as_mapping_mut()
            .ok_or_else(|| format!("settings key {key} is not a mapping"))
    }
    let provider = mapping(mapping(document, "channels")?, provider)?;
    for (key, value) in fields {
        let key = Yaml::from(key.as_str());
        if value.is_null() {
            provider.remove(&key);
        } else {
            provider.insert(
                key,
                serde_yaml::to_value(value).map_err(|_| "Could not encode a channel field")?,
            );
        }
    }
    Ok(())
}

pub fn set_purpose(
    orch: &Orchestrator,
    provider: &str,
    purpose: Option<&str>,
) -> Result<(), String> {
    if !PROVIDERS.contains(&provider) {
        return Err("Unknown channel provider".into());
    }
    let fields = BTreeMap::from([("purpose".into(), json!(normalize_purpose(purpose)?))]);
    settings::mutate_workspace_settings(
        &orch.config_dir,
        &format!("channels: {provider} purpose"),
        |root| write_provider_fields(root, provider, &fields),
    )
}

pub fn restart(provider: &str) {
    match provider {
        "telegram" => super::retry_telegram_admission(),
        "discord" => super::retry_discord_admission(),
        "imessage" => super::retry_admission(),
        _ => (),
    }
}

fn validate_enabled(provider: &str, config: &Value) -> Result<(), String> {
    match provider {
        "telegram" | "discord" => {
            let valid_destination = if provider == "telegram" {
                config["chatId"]
                    .as_str()
                    .is_some_and(|id| id.parse::<i64>().is_ok())
            } else {
                config["guildId"]
                    .as_str()
                    .is_some_and(|id| id.parse::<u64>().is_ok())
            };
            let valid_users = config["allowFrom"].as_array().is_some_and(|users| {
                !users.is_empty()
                    && users
                        .iter()
                        .all(|id| id.as_str().is_some_and(|id| id.parse::<u64>().is_ok()))
            });
            if !valid_destination || !valid_users {
                return Err(format!("Enabled {provider} channels need a numeric destination and at least one numeric allowed user ID"));
            }
        }
        "imessage"
            if config["executor"]
                .as_str()
                .is_none_or(|name| name.trim().is_empty()) =>
        {
            return Err("Enabled iMessage channels need a named executor".into());
        }
        _ => {}
    }
    Ok(())
}

fn validate_token(provider: &str, config: &Value, token: &str) -> Result<(), String> {
    if token.trim().is_empty() {
        return Err(format!("{provider} token cannot be empty"));
    }
    if provider == "telegram" {
        let allowed: Vec<String> = serde_json::from_value(config["allowFrom"].clone())
            .map_err(|_| "Could not validate Telegram allowlist")?;
        if let Some(error) = super::telegram_identity_error(
            config["chatId"].as_str().unwrap_or_default(),
            &allowed,
            token,
        ) {
            return Err(error);
        }
    }
    Ok(())
}

fn write_token(
    guard: &credential_witness::CredentialMutationGuard,
    provider: &str,
    token: Option<&str>,
) -> Result<(), String> {
    let (server, _) = token_info(provider)?;
    match token {
        Some(token) => secrets::set_secret_locked(guard, server, "BOT_TOKEN", token.trim()),
        None => secrets::delete_secret_locked(guard, server, "BOT_TOKEN"),
    }
    .map_err(|_| {
        format!("{provider} token write did not settle; check token settings before retrying")
    })
}

pub fn update_token(
    orch: &Orchestrator,
    provider: &str,
    token: Option<&str>,
) -> Result<(), String> {
    settings::with_settings_revision(&orch.config_dir, None, || {
        let guard =
            credential_witness::acquire().map_err(|_| "Could not lock channel credentials")?;
        if let Some(token) = token {
            let config = settings::load_settings_snapshot(&orch.config_dir)
                .map_err(|_| "Could not read channel settings")?;
            let config = serde_json::to_value(config.channels)
                .map_err(|_| "Could not project channel settings")?;
            validate_token(provider, &config[provider], token)?;
        }
        let result = write_token(&guard, provider, token);
        restart(provider);
        result
    })
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum TokenChange {
    Set,
    Replace,
    Delete,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct ChannelIntent {
    app: BTreeMap<String, Value>,
    imessage: BTreeMap<String, Value>,
    telegram: BTreeMap<String, Value>,
    discord: BTreeMap<String, Value>,
}

type DiffRow = (Vec<String>, Option<Value>, Option<Value>);
type Fields = BTreeMap<String, Value>;

pub struct SettingsCandidate {
    pub value: Value,
    pub from_digest: String,
    pub diff: Vec<DiffRow>,
    pub consequences: Vec<String>,
    pub requires_luv: bool,
    pub secret_slots: Vec<String>,
    fields: BTreeMap<&'static str, Fields>,
    tokens: BTreeMap<&'static str, TokenChange>,
    next: Value,
    restarts: BTreeSet<&'static str>,
}

fn allowed_field(provider: &str, key: &str) -> bool {
    match key {
        "purpose" => true,
        "enabled" | "allowFrom" | "inboundCapabilities" | "route" => provider != "app",
        "to" | "executor" => provider == "imessage",
        "chatId" => provider == "telegram",
        "guildId" => provider == "discord",
        _ => false,
    }
}

fn normalize_field(key: &str, value: &mut Value) -> Result<(), String> {
    safe_value(value)?;
    let valid = match key {
        "purpose" => {
            if !value.is_null() && !value.is_string() {
                return Err("Channel purpose must be text or null".into());
            }
            *value = json!(normalize_purpose(value.as_str())?);
            true
        }
        "executor" => value.is_null() || value.is_string(),
        "chatId" | "guildId" | "to" => value.is_string(),
        "enabled" => value.is_boolean(),
        "allowFrom" => value
            .as_array()
            .is_some_and(|v| v.iter().all(Value::is_string)),
        "route" | "inboundCapabilities" => {
            let allowed = if key == "route" {
                ["question", "permission", "notify"]
            } else {
                ["permissions", "answers", "freeText"]
            };
            value.as_object().is_some_and(|v| {
                v.len() == allowed.len()
                    && allowed
                        .iter()
                        .all(|k| v.get(*k).is_some_and(Value::is_boolean))
            })
        }
        _ => false,
    };
    valid
        .then_some(())
        .ok_or_else(|| format!("Invalid value for channel field {key}"))
}

fn widens(key: &str, old: &Value, new: &Value) -> bool {
    match key {
        "enabled" => new == &Value::Bool(true),
        "purpose" => old.as_str().is_none_or(|s| s.trim().is_empty()) && new.is_string(),
        "route" | "inboundCapabilities" => new.as_object().is_some_and(|flags| {
            flags
                .iter()
                .any(|(flag, value)| value == &Value::Bool(true) && old[flag] != *value)
        }),
        "allowFrom" => new.as_array().is_some_and(|ids| {
            ids.iter()
                .any(|id| !old.as_array().is_some_and(|old| old.contains(id)))
        }),
        _ => true,
    }
}

impl SettingsCandidate {
    pub async fn apply<'a>(
        &self,
        orch: &Orchestrator,
        secret: impl Fn(&str) -> Option<&'a str>,
    ) -> Result<String, String> {
        self.commit(orch, &secret)?;
        let mut outcomes = Vec::new();
        for (&provider, &change) in &self.tokens {
            if change == TokenChange::Delete {
                outcomes.push(format!("Deleted the {provider} token."));
                continue;
            }
            let (_, slot) = token_info(provider)?;
            let token = secret(slot)
                .ok_or("Channel token was saved, but account identity could not be resolved")?
                .trim();
            let identify = async {
                if provider == "telegram" {
                    super::telegram::identify_bot(token).await
                } else {
                    super::discord::identify_bot(token).await
                }
            };
            match tokio::time::timeout(std::time::Duration::from_secs(10), identify).await {
                Ok(Ok(account)) => outcomes.push(format!("{provider} token saved for {account}.")),
                _ => outcomes.push(format!(
                    "{provider} token saved, but the provider did not resolve the bot account."
                )),
            }
        }
        Ok(outcomes.join(" "))
    }

    pub fn load(orch: &Orchestrator, value: Value, expected: Option<&str>) -> Result<Self, String> {
        let (before, digest) = settings_snapshot(orch)?;
        Self::build(before, digest, value, expected)
    }

    fn build(
        before: Value,
        digest: String,
        value: Value,
        expected: Option<&str>,
    ) -> Result<Self, String> {
        if expected.is_some_and(|expected| expected != digest) {
            return Err(
                "Channel settings or token generations changed; review a fresh draft".into(),
            );
        }
        safe_value(&value)?;
        let intent: ChannelIntent = serde_json::from_value(value)
            .map_err(|_| "Expected a channel patch keyed by app, imessage, telegram or discord")?;
        let mut candidate = Self {
            value: json!({}),
            from_digest: digest,
            diff: Vec::new(),
            consequences: Vec::new(),
            requires_luv: false,
            secret_slots: Vec::new(),
            fields: BTreeMap::new(),
            tokens: BTreeMap::new(),
            next: before.clone(),
            restarts: BTreeSet::new(),
        };
        for (provider, mut fields) in PROVIDERS.into_iter().zip([
            intent.app,
            intent.imessage,
            intent.telegram,
            intent.discord,
        ]) {
            let mut normalized = serde_json::Map::new();
            let mut widens_reach = false;
            if let Some(operation) = fields.remove("token") {
                let (_, slot) = token_info(provider)?;
                let change: TokenChange = serde_json::from_value(operation.clone())
                    .map_err(|_| "Token intent must be set, replace or delete; enter the token only at confirmation")?;
                let present = before[provider]["tokenPresent"] == Value::Bool(true);
                if (change == TokenChange::Set) == present {
                    return Err(format!(
                        "{provider} token presence does not match the requested operation"
                    ));
                }
                normalized.insert("token".into(), operation.clone());
                candidate.diff.push((
                    vec![provider.into(), "token".into()],
                    Some(json!(if present { "Set" } else { "Not set" })),
                    Some(json!(match change {
                        TokenChange::Set => "Set at confirmation",
                        TokenChange::Replace => "Replace at confirmation",
                        TokenChange::Delete => "Delete",
                    })),
                ));
                if change == TokenChange::Delete {
                    candidate.consequences.push(format!(
                        "Deleting the {provider} token takes the channel offline."
                    ));
                } else {
                    candidate.secret_slots.push(slot.into());
                    candidate.requires_luv = true;
                    candidate.consequences.push(format!("The {provider} account is determined by the token entered at confirmation."));
                }
                candidate.tokens.insert(provider, change);
                candidate.restarts.insert(provider);
            }
            for (key, mut value) in fields {
                if !allowed_field(provider, &key) {
                    return Err(format!("Unknown {provider} channel field: {key}"));
                }
                normalize_field(&key, &mut value)?;
                normalized.insert(key.clone(), value.clone());
                let old = &before[provider][&key];
                if *old == value {
                    continue;
                }
                widens_reach |= widens(&key, old, &value);
                candidate.diff.push((
                    vec![provider.into(), key.clone()],
                    (!old.is_null()).then(|| old.clone()),
                    (!value.is_null()).then(|| value.clone()),
                ));
                candidate.next[provider][&key] = value.clone();
                if key != "purpose" {
                    candidate.restarts.insert(provider);
                }
                candidate
                    .fields
                    .entry(provider)
                    .or_default()
                    .insert(key, value);
            }
            candidate.requires_luv |= widens_reach;
            if matches!(provider, "telegram" | "discord")
                && (widens_reach || candidate.tokens.contains_key(provider))
                && before[provider]["tokenPresent"] == Value::Bool(true)
            {
                candidate.consequences.push(format!(
                    "The current {provider} bot account could not be identified from saved settings."
                ));
            }
            if !normalized.is_empty() {
                candidate.value[provider] = Value::Object(normalized);
            }
        }
        for provider in &candidate.restarts {
            if candidate.fields.get(provider).is_some_and(|fields| {
                fields.keys().any(|key| {
                    matches!(
                        key.as_str(),
                        "enabled" | "chatId" | "guildId" | "allowFrom" | "executor"
                    )
                })
            }) && candidate.next[*provider]["enabled"] == Value::Bool(true)
            {
                validate_enabled(provider, &candidate.next[*provider])?;
            }
            candidate
                .consequences
                .push(format!("The runner will restart the {provider} adapter."));
        }
        Ok(candidate)
    }

    fn commit<'a>(
        &self,
        orch: &Orchestrator,
        secret: impl Fn(&str) -> Option<&'a str>,
    ) -> Result<(), String> {
        settings::with_settings_revision(&orch.config_dir, None, || {
            let guard =
                credential_witness::acquire().map_err(|_| "Could not lock channel credentials")?;
            let (before, digest) = snapshot(&orch.config_dir)?;
            let candidate =
                Self::build(before, digest, self.value.clone(), Some(&self.from_digest))?;
            let mut prepared = BTreeMap::new();
            for (&provider, &change) in &candidate.tokens {
                if change != TokenChange::Delete {
                    let (_, slot) = token_info(provider)?;
                    let token = secret(slot).ok_or("A fresh channel token is required")?;
                    validate_token(provider, &candidate.next[provider], token)?;
                    prepared.insert(provider, token);
                }
            }
            if candidate.fields.get("telegram").is_some_and(|fields| {
                fields.contains_key("chatId") || fields.contains_key("allowFrom")
            }) && !candidate.tokens.contains_key("telegram")
            {
                let stored = crate::security::broker::web_provider_key(
                    "channel/telegram",
                    "BOT_TOKEN",
                    "validate Telegram channel settings",
                )
                .map_err(|_| "Could not validate the stored Telegram token")?;
                if let Some(token) = stored.as_ref() {
                    let config = &candidate.next["telegram"];
                    let allowed: Vec<String> = serde_json::from_value(config["allowFrom"].clone())
                        .map_err(|_| "Could not validate Telegram allowlist")?;
                    if let Some(error) = super::telegram_identity_error_for_brokered_token(
                        config["chatId"].as_str().unwrap_or_default(),
                        &allowed,
                        token,
                    ) {
                        return Err(error);
                    }
                }
            }
            if !candidate.fields.is_empty() {
                settings::mutate_workspace_settings(
                    &orch.config_dir,
                    "Update channel settings",
                    |document| {
                        for (provider, fields) in &candidate.fields {
                            write_provider_fields(document, provider, fields)?;
                        }
                        Ok(())
                    },
                )?;
            }
            let mut settled = Vec::new();
            for &provider in candidate.tokens.keys() {
                if let Err(error) = write_token(&guard, provider, prepared.get(provider).copied()) {
                    for provider in &candidate.restarts {
                        restart(provider);
                    }
                    let config = if candidate.fields.is_empty() {
                        "No channel settings changed."
                    } else {
                        "Channel settings (including any purpose changes) were saved."
                    };
                    let previous = if settled.is_empty() {
                        "No earlier token operation settled.".into()
                    } else {
                        format!(
                            "Earlier token operations settled for {}.",
                            settled.join(", ")
                        )
                    };
                    return Err(format!(
                        "{config} {previous} {error}. Later token operations were not attempted."
                    ));
                }
                settled.push(provider);
            }
            for provider in &candidate.restarts {
                restart(provider);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replacing_a_present_token_invalidates_the_same_projection() {
        secrets::mock_keychain::install();
        let dir = tempfile::tempdir().unwrap();
        let server = "channel/telegram";
        let sentinel = "123:sentinel-channel-approval";
        secrets::set_secret(server, "BOT_TOKEN", sentinel).unwrap();
        let (before, digest) = snapshot(dir.path()).unwrap();
        secrets::set_secret(server, "BOT_TOKEN", "456:another-token").unwrap();
        let (after, changed_digest) = snapshot(dir.path()).unwrap();
        secrets::delete_secret(server, "BOT_TOKEN").unwrap();
        assert_eq!(before, after);
        assert_ne!(digest, changed_digest);
        let fact = before.to_string();
        assert!(!fact.contains(sentinel));
        assert!(!fact.contains(&hex::encode(Sha256::digest(sentinel.as_bytes()))));
        assert!(SettingsCandidate::build(
            after,
            changed_digest,
            json!({"telegram":{"purpose":"my phone"}}),
            Some(&digest)
        )
        .is_err());
        assert!(
            validate_token("telegram", &json!({"allowFrom":["123"]}), sentinel)
                .is_err_and(|e| !e.contains(sentinel))
        );
    }

    #[test]
    fn channel_intent_keeps_secrets_out_and_distinguishes_reach_expansion() {
        let current = json!({
            "app": {"purpose": "ordinary"},
            "imessage": {"enabled":true},
            "telegram": {"enabled":true,"tokenPresent":true},
            "discord": {"enabled":false,"tokenPresent":false}
        });
        let build = |patch| {
            SettingsCandidate::build(current.clone(), "baseline".into(), patch, Some("baseline"))
        };
        let reduced = build(
            json!({"app":{"purpose":"reworded"}, "telegram":{"enabled":false,"token":"delete"}}),
        )
        .unwrap();
        assert!(!reduced.requires_luv);
        assert!(reduced.secret_slots.is_empty());
        assert!(reduced
            .consequences
            .iter()
            .any(|line| line.contains("offline")));
        let widened = build(json!({"telegram":{"purpose":"my phone","token":"replace"}, "discord":{"enabled":true,"guildId":"123","allowFrom":["456"],"token":"set"}})).unwrap();
        assert!(widened.requires_luv);
        assert_eq!(widened.secret_slots, ["telegramToken", "discordToken"]);
        assert_eq!(widened.restarts.len(), 2);
        for invalid in [
            json!({"telegram":{"token":"sentinel-secret"}}),
            json!({"telegram":{"purpose":"\u{202e}spoof"}}),
            json!({"imessage":{"token":"set"}}),
            json!({"relay":{"enabled":true}}),
            json!({"telegram":{"token":"set"}}),
        ] {
            let error = build(invalid).err().expect("invalid channel patch");
            assert!(!error.contains("sentinel-secret"));
        }
    }
}
