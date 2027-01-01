use crate::config::{secrets, settings};
use crate::orchestrator::Orchestrator;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const PROVIDERS: [&str; 2] = ["imessage", "telegram"];
pub(crate) const PREFERRED_TRANSPORT: &str = "preferredTransport";
const TOKENS: [(&str, &str, &str); 1] = [("telegram", "channel/telegram", "telegramToken")];

fn token_info(provider: &str) -> Result<(&'static str, &'static str), String> {
    TOKENS
        .iter()
        .find_map(|(name, server, slot)| (*name == provider).then_some((*server, *slot)))
        .ok_or_else(|| "Only Telegram has a channel token".into())
}

fn projection(config_dir: &std::path::Path) -> Result<Value, String> {
    let settings = settings::load_settings_snapshot(config_dir)
        .map_err(|_| "Could not read channel settings")?;
    let mut value = serde_json::to_value(settings.channels)
        .map_err(|_| "Could not project channel settings")?;
    value
        .as_object_mut()
        .expect("channels serialize as an object")
        .remove("defaultProject");
    Ok(value)
}

fn config_digest(mut value: Value) -> String {
    for (provider, ..) in TOKENS {
        if let Some(fields) = value.get_mut(provider).and_then(Value::as_object_mut) {
            fields.remove("tokenPresent");
        }
    }
    hex::encode(Sha256::digest(value.to_string()))
}

pub(crate) fn saved_config_digest(config_dir: &std::path::Path) -> Result<String, String> {
    projection(config_dir).map(config_digest)
}

fn snapshot(config_dir: &std::path::Path) -> Result<(Value, String), String> {
    let mut value = projection(config_dir)?;
    let mut generations = BTreeMap::new();
    for (provider, server, _) in TOKENS {
        let generation = || match secrets::static_witness(server) {
            secrets::StaticWitness::Absent => Ok(None),
            secrets::StaticWitness::Stable(generation) => Ok(Some(generation)),
            _ => Err(format!("The {provider} token cannot be read right now")),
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

fn mapping<'a>(
    parent: &'a mut serde_yaml::Mapping,
    key: &str,
) -> Result<&'a mut serde_yaml::Mapping, String> {
    use serde_yaml::{Mapping, Value as Yaml};
    let value = parent.entry(Yaml::from(key)).or_insert(Yaml::Null);
    if value.is_null() {
        *value = Yaml::Mapping(Mapping::new());
    }
    value
        .as_mapping_mut()
        .ok_or_else(|| format!("settings key {key} is not a mapping"))
}

fn write_field(target: &mut serde_yaml::Mapping, key: &str, value: &Value) -> Result<(), String> {
    let key = serde_yaml::Value::from(key);
    if value.is_null() {
        target.remove(&key);
    } else {
        target.insert(
            key,
            serde_yaml::to_value(value).map_err(|_| "Could not encode a channel field")?,
        );
    }
    Ok(())
}

// WHY: the preference holds no credential, so saving it must not read the channel
// tokens: a locked secret store would refuse it.
pub(crate) fn save_preferred_transport(
    config_dir: &std::path::Path,
    next: Option<super::ConversationProvider>,
) -> Result<bool, String> {
    settings::mutate_workspace_settings(config_dir, "Update channel settings", |document| {
        let channels = mapping(document, "channels")?;
        let before = channels.get(PREFERRED_TRANSPORT).cloned();
        write_field(channels, PREFERRED_TRANSPORT, &json!(next))?;
        Ok(before.as_ref() != channels.get(PREFERRED_TRANSPORT))
    })
}

pub(crate) fn parse_transport(
    value: &Value,
) -> Result<Option<super::ConversationProvider>, String> {
    serde_json::from_value(value.clone())
        .map_err(|_| format!("{PREFERRED_TRANSPORT} must be imessage, telegram or null"))
}

pub fn restart(provider: &str) {
    match provider {
        "telegram" => super::retry_telegram_admission(),
        "imessage" => super::retry_admission(),
        _ => (),
    }
}

fn validate_enabled(provider: &str, config: &Value) -> Result<(), String> {
    match provider {
        "telegram" => {
            let valid_destination = config["chatId"]
                .as_str()
                .is_some_and(|id| id.parse::<i64>().is_ok());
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

fn write_token(provider: &str, token: Option<&str>) -> Result<(), String> {
    let (server, _) = token_info(provider)?;
    match token {
        Some(token) => secrets::set_secret(server, "BOT_TOKEN", token.trim()),
        None => secrets::delete_secret(server, "BOT_TOKEN"),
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
        if let Some(token) = token {
            let config = settings::load_settings_snapshot(&orch.config_dir)
                .map_err(|_| "Could not read channel settings")?;
            let config = serde_json::to_value(config.channels)
                .map_err(|_| "Could not project channel settings")?;
            validate_token(provider, &config[provider], token)?;
        }
        let result = write_token(provider, token);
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
    imessage: BTreeMap<String, Value>,
    telegram: BTreeMap<String, Value>,
}

type DiffRow = (Vec<String>, Option<Value>, Option<Value>);
type Fields = BTreeMap<String, Value>;

pub struct SettingsCandidate {
    pub value: Value,
    pub from_digest: String,
    pub config_digest: String,
    pub diff: Vec<DiffRow>,
    pub consequences: Vec<String>,
    pub requires_luv: bool,
    pub secret_slots: Vec<String>,
    fields: BTreeMap<&'static str, Fields>,
    preferred_transport: Option<Value>,
    tokens: BTreeMap<&'static str, TokenChange>,
    next: Value,
    restarts: BTreeSet<&'static str>,
}

fn allowed_field(provider: &str, key: &str) -> bool {
    match key {
        "enabled" | "allowFrom" => true,
        "to" | "executor" => provider == "imessage",
        "chatId" => provider == "telegram",
        _ => false,
    }
}

fn validate_field(key: &str, value: &Value) -> Result<(), String> {
    safe_value(value)?;
    let valid = match key {
        "executor" => value.is_null() || value.is_string(),
        "chatId" | "to" => value.is_string(),
        "enabled" => value.is_boolean(),
        "allowFrom" => value
            .as_array()
            .is_some_and(|v| v.iter().all(Value::is_string)),
        _ => false,
    };
    valid
        .then_some(())
        .ok_or_else(|| format!("Invalid value for channel field {key}"))
}

fn widens(key: &str, old: &Value, new: &Value) -> bool {
    match key {
        "enabled" => new == &Value::Bool(true),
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
            let identify = super::telegram::identify_bot(token);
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
        mut value: Value,
        expected: Option<&str>,
    ) -> Result<Self, String> {
        if expected.is_some_and(|expected| expected != digest) {
            return Err(
                "Channel settings or token generations changed; review a fresh draft".into(),
            );
        }
        safe_value(&value)?;
        let preferred = value
            .as_object_mut()
            .and_then(|fields| fields.remove(PREFERRED_TRANSPORT));
        let intent: ChannelIntent = serde_json::from_value(value).map_err(|_| {
            "Expected a channel patch keyed by imessage, telegram or preferredTransport"
        })?;
        let mut candidate = Self {
            value: json!({}),
            from_digest: digest,
            config_digest: config_digest(before.clone()),
            diff: Vec::new(),
            consequences: Vec::new(),
            requires_luv: false,
            secret_slots: Vec::new(),
            fields: BTreeMap::new(),
            preferred_transport: None,
            tokens: BTreeMap::new(),
            next: before.clone(),
            restarts: BTreeSet::new(),
        };
        if let Some(preferred) = preferred {
            parse_transport(&preferred)?;
            let old = &before[PREFERRED_TRANSPORT];
            if *old != preferred {
                candidate.diff.push((
                    vec![PREFERRED_TRANSPORT.into()],
                    (!old.is_null()).then(|| old.clone()),
                    (!preferred.is_null()).then(|| preferred.clone()),
                ));
                candidate.preferred_transport = Some(preferred.clone());
            }
            candidate.value[PREFERRED_TRANSPORT] = preferred;
        }
        for (provider, mut fields) in PROVIDERS
            .into_iter()
            .zip([intent.imessage, intent.telegram])
        {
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
            for (key, value) in fields {
                if !allowed_field(provider, &key) {
                    return Err(format!("Unknown {provider} channel field: {key}"));
                }
                validate_field(&key, &value)?;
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
                candidate.restarts.insert(provider);
                candidate
                    .fields
                    .entry(provider)
                    .or_default()
                    .insert(key, value);
            }
            candidate.requires_luv |= widens_reach;
            if provider == "telegram"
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
            let saves = !candidate.fields.is_empty() || candidate.preferred_transport.is_some();
            if saves {
                settings::mutate_workspace_settings(
                    &orch.config_dir,
                    "Update channel settings",
                    |document| {
                        let channels = mapping(document, "channels")?;
                        if let Some(preferred) = &candidate.preferred_transport {
                            write_field(channels, PREFERRED_TRANSPORT, preferred)?;
                        }
                        for (provider, fields) in &candidate.fields {
                            let provider = mapping(channels, provider)?;
                            for (key, value) in fields {
                                write_field(provider, key, value)?;
                            }
                        }
                        Ok(())
                    },
                )?;
            }
            let mut settled = Vec::new();
            for &provider in candidate.tokens.keys() {
                if let Err(error) = write_token(provider, prepared.get(provider).copied()) {
                    for provider in &candidate.restarts {
                        restart(provider);
                    }
                    let config = if saves {
                        "Channel settings were saved."
                    } else {
                        "No channel settings changed."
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
        crate::security::secret_store::open_for_test();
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
            json!({"telegram":{"allowFrom":["456"]}}),
            Some(&digest)
        )
        .is_err());
        assert!(
            validate_token("telegram", &json!({"allowFrom":["123"]}), sentinel)
                .is_err_and(|e| !e.contains(sentinel))
        );
    }

    #[test]
    fn a_preferred_transport_needs_no_touch_id_and_restarts_nothing() {
        let current = json!({
            "imessage": {"enabled":true, "to":"+15551234567"},
            "telegram": {"enabled":true, "tokenPresent":true},
            "preferredTransport": "imessage"
        });
        let build = |patch| {
            SettingsCandidate::build(current.clone(), "baseline".into(), patch, Some("baseline"))
        };
        for (next, to) in [
            (json!("telegram"), Some(json!("telegram"))),
            (Value::Null, None),
        ] {
            let candidate = build(json!({"preferredTransport": next})).unwrap();
            assert!(!candidate.requires_luv);
            assert!(candidate.restarts.is_empty() && candidate.consequences.is_empty());
            assert_eq!(candidate.value, json!({"preferredTransport": next}));
            assert_eq!(
                candidate.diff,
                [(
                    vec!["preferredTransport".to_string()],
                    Some(json!("imessage")),
                    to
                )]
            );
        }
        let same = build(json!({"preferredTransport": "imessage"})).unwrap();
        assert!(same.diff.is_empty() && same.preferred_transport.is_none());
        for invalid in [json!("sms"), json!(true), json!({"provider": "telegram"})] {
            let error = build(json!({"preferredTransport": invalid})).err().unwrap();
            assert!(error.contains("imessage, telegram or null"), "{error}");
        }
        let mixed = build(json!({
            "preferredTransport": "telegram",
            "imessage": {"to": "+15557654321"}
        }))
        .unwrap();
        assert!(mixed.requires_luv);
        assert_eq!(mixed.restarts, BTreeSet::from(["imessage"]));
    }

    #[test]
    fn channel_intent_keeps_secrets_out_and_distinguishes_reach_expansion() {
        let current = json!({
            "imessage": {"enabled":true},
            "telegram": {"enabled":true,"tokenPresent":true}
        });
        let build = |patch| {
            SettingsCandidate::build(current.clone(), "baseline".into(), patch, Some("baseline"))
        };
        let reduced = build(json!({"telegram":{"enabled":false,"token":"delete"}})).unwrap();
        assert!(!reduced.requires_luv);
        assert!(reduced.secret_slots.is_empty());
        assert!(reduced
            .consequences
            .iter()
            .any(|line| line.contains("offline")));
        let widened =
            build(json!({"telegram":{"token":"replace","chatId":"123","allowFrom":["456"]}}))
                .unwrap();
        assert!(widened.requires_luv);
        assert_eq!(widened.secret_slots, ["telegramToken"]);
        assert_eq!(widened.restarts.len(), 1);
        for invalid in [
            json!({"telegram":{"token":"sentinel-secret"}}),
            json!({"telegram":{"purpose":"old purpose"}}),
            json!({"app":{"purpose":"old purpose"}}),
            json!({"telegram":{"chatId":"\u{202e}spoof"}}),
            json!({"imessage":{"token":"set"}}),
            json!({"relay":{"enabled":true}}),
            json!({"imessage":{"inboundPolicy":"bounded"}}),
            json!({"imessage":{"inboundCapabilities":{"permissions":true,"answers":true,"freeText":false}}}),
            json!({"telegram":{"route":{"question":true,"permission":true,"notify":false}}}),
            json!({"telegram":{"token":"set"}}),
        ] {
            let error = build(invalid).err().expect("invalid channel patch");
            assert!(!error.contains("sentinel-secret"));
        }
    }
}
