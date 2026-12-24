use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::adjustment::Adjustment;

#[derive(Deserialize)]
#[serde(transparent)]
pub struct ConfirmationSecrets(
    #[serde(deserialize_with = "deserialize_confirmation_secrets")]
    BTreeMap<String, zeroize::Zeroizing<String>>,
);

fn deserialize_confirmation_secrets<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, zeroize::Zeroizing<String>>, D::Error> {
    struct Values;

    impl<'de> serde::de::Visitor<'de> for Values {
        type Value = BTreeMap<String, zeroize::Zeroizing<String>>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("named confirmation secrets")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> Result<Self::Value, M::Error> {
            let mut values = BTreeMap::new();
            while let Some(name) = map.next_key::<String>()? {
                let value = zeroize::Zeroizing::new(map.next_value::<String>()?);
                if values.insert(name, value).is_some() {
                    return Err(serde::de::Error::custom("Duplicate confirmation slot"));
                }
            }
            Ok(values)
        }
    }

    deserializer.deserialize_map(Values)
}

impl fmt::Debug for ConfirmationSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConfirmationSecrets([redacted])")
    }
}

impl Serialize for ConfirmationSecrets {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(slot, value)| (slot, value.as_str())))
    }
}

impl ConfirmationSecrets {
    pub fn bind(&self, slots: &[String]) -> Result<(), String> {
        if slots.len() != self.0.len()
            || slots
                .iter()
                .any(|slot| self.get(slot).is_none_or(|value| value.trim().is_empty()))
        {
            return Err("Supply exactly the required confirmation slots".into());
        }
        Ok(())
    }

    pub fn get(&self, slot: &str) -> Option<&str> {
        self.0.get(slot).map(|value| value.as_str())
    }

    pub fn take(&mut self, slot: &str) -> Option<zeroize::Zeroizing<String>> {
        self.0.remove(slot)
    }
}

pub const KIND: &str = "secret_slot";

pub const VALUE_SHAPED_REFUSAL: &str =
    "A secret_slot request never carries the value; the operator supplies it on the card.";

pub const MAX_FIELDS: usize = 8;

pub const MAX_IMPORT_BYTES: u64 = 64 * 1024;

const VALUE_KEYS: &[&str] = &["value", "secret", "password", "token"];

const SPEC_KEYS: &[&str] = &[
    "name",
    "label",
    "description",
    "fields",
    "consumer",
    "audience",
    "scope",
];

const TARGET_KEYS: &[&str] = &["slot", "suggestedImport", "rotate"];

const LIFTED_SPEC: &str = "a slot's name, label, fields, consumer and audience live in `slot`";
const BARE_FIELD: &str = "a field given as a name is labelled by its name";
const DEFAULT_SCOPE: &str = "an omitted scope is the workspace";

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub enum SlotScope {
    #[default]
    Workspace,
    Project {
        project_id: String,
    },
}

impl SlotScope {
    pub fn key(&self) -> String {
        match self {
            Self::Workspace => "ws".to_string(),
            Self::Project { project_id } => format!("project:{project_id}"),
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        match key {
            "ws" => Some(Self::Workspace),
            _ => key
                .strip_prefix("project:")
                .filter(|id| !id.is_empty())
                .map(|id| Self::Project {
                    project_id: id.to_string(),
                }),
        }
    }

    pub fn label(&self) -> String {
        match self {
            Self::Workspace => "workspace".to_string(),
            Self::Project { project_id } => format!("project {project_id}"),
        }
    }
}

impl Serialize for SlotScope {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Workspace => serializer.serialize_str("workspace"),
            Self::Project { project_id } => {
                let mut map = Map::new();
                map.insert("project".into(), Value::String(project_id.clone()));
                Value::Object(map).serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for SlotScope {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = Value::deserialize(deserializer)?;
        match &value {
            Value::String(text) if text == "workspace" => Ok(Self::Workspace),
            Value::Object(map) if map.len() == 1 => match map.get("project") {
                Some(Value::String(id)) if !id.trim().is_empty() => Ok(Self::Project {
                    project_id: id.trim().to_string(),
                }),
                _ => Err(D::Error::custom(
                    "scope is \"workspace\" or {\"project\":\"<project id>\"}",
                )),
            },
            _ => Err(D::Error::custom(
                "scope is \"workspace\" or {\"project\":\"<project id>\"}",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotField {
    pub name: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SlotConsumerSpec {
    StorageBackend,
    McpServer { server: String },
}

impl SlotConsumerSpec {
    pub fn label(&self) -> String {
        match self {
            Self::StorageBackend => "storage backend".to_string(),
            Self::McpServer { server } => format!("MCP server {server}"),
        }
    }

    pub fn tag(&self) -> &'static str {
        match self {
            Self::StorageBackend => "storage_backend",
            Self::McpServer { .. } => "mcp_server",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretSlotSpec {
    pub name: String,
    #[serde(default)]
    pub scope: SlotScope,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub fields: Vec<SlotField>,
    pub consumer: SlotConsumerSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SuggestedImport {
    pub path: String,
    #[serde(default)]
    pub map: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretSlotTarget {
    pub slot: SecretSlotSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_import: Option<SuggestedImport>,
    #[serde(default)]
    pub rotate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretSlotBinding {
    pub scope: SlotScope,
    pub consumer: SlotConsumerSpec,
    #[serde(default)]
    pub audience: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotSource {
    Typed,
    File,
}

impl SlotSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Typed => "typed",
            Self::File => "file",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretSlotPresence {
    pub slot_ref: String,
    pub name: String,
    pub scope: SlotScope,
    pub label: String,
    pub fields: Vec<String>,
    pub generation: u64,
    pub set_at: i64,
    pub consumer: SlotConsumerSpec,
    #[serde(default)]
    pub audience: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_by: Option<crate::identity::VerificationMethod>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotMcpFacts {
    pub server: String,
    pub transport: String,
    pub fingerprint: String,
    #[serde(default)]
    pub origin: Option<String>,
    #[serde(default)]
    pub digest: String,
    #[serde(default)]
    pub runs: Option<SlotMcpRuns>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotMcpRuns {
    pub program: String,
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    pub slot_env: Vec<String>,
    pub other_env: Vec<String>,
}

fn first_generation() -> u64 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretSlotFacts {
    pub spec: SecretSlotSpec,
    #[serde(default)]
    pub suggested_import: Option<SuggestedImport>,
    pub replace: bool,
    #[serde(default)]
    pub current: Option<SecretSlotPresence>,
    #[serde(default = "first_generation")]
    pub next_generation: u64,
    #[serde(default)]
    pub mcp: Option<SlotMcpFacts>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub binding_fixed: bool,
}

pub fn prompt_reason(
    name: &str,
    fields: usize,
    binding: &SecretSlotBinding,
    path: Option<&str>,
) -> String {
    let plural = if fields == 1 { "field" } else { "fields" };
    let mut text = format!(
        "store secret \"{name}\" ({fields} {plural}) for {}",
        binding.consumer.label()
    );
    match &binding.audience {
        Some(audience) => text.push_str(&format!(" at {audience}")),
        None => text.push_str(" with no audience"),
    }
    if let Some(path) = path {
        text.push_str(&format!(" from {path}"));
    }
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

pub fn valid_slot_name(name: &str) -> bool {
    let segments: Vec<&str> = name.split('.').collect();
    !name.is_empty()
        && segments.len() <= 4
        && segments.iter().all(|segment| {
            let mut chars = segment.chars();
            chars.next().is_some_and(|c| c.is_ascii_lowercase())
                && segment.len() <= 32
                && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        })
        && crate::identity::CredentialRef::new(name).is_ok()
}

pub fn valid_field_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && name.len() <= 64
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub fn valid_slot_ref(slot_ref: &str) -> bool {
    slot_ref
        .strip_prefix("secret-store/sl_")
        .is_some_and(|hex| {
            hex.len() == 32
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

impl SecretSlotSpec {
    pub fn validate(&self) -> Result<(), String> {
        if !valid_slot_name(&self.name) {
            return Err(format!(
                "`{}` is not a slot name: use up to four dot-separated lowercase segments, each a letter then letters, digits or hyphens (`s3.cairn`)",
                self.name
            ));
        }
        if self.label.trim().is_empty() || self.label.len() > 200 {
            return Err("A secret slot needs a label of at most 200 bytes".into());
        }
        if self
            .description
            .as_ref()
            .is_some_and(|description| description.len() > 4096)
        {
            return Err("A secret slot's description is at most 4096 bytes".into());
        }
        if self.fields.is_empty() || self.fields.len() > MAX_FIELDS {
            return Err(format!(
                "A secret slot has between 1 and {MAX_FIELDS} fields"
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        for field in &self.fields {
            if !valid_field_name(&field.name) {
                return Err(format!(
                    "`{}` is not a field name: a letter then letters, digits or underscores, at most 64",
                    field.name
                ));
            }
            if field.label.trim().is_empty() || field.label.len() > 200 {
                return Err(format!(
                    "Field `{}` needs a label of at most 200 bytes",
                    field.name
                ));
            }
            if !seen.insert(field.name.as_str()) {
                return Err(format!("Field `{}` is named twice", field.name));
            }
        }
        if let SlotConsumerSpec::McpServer { server } = &self.consumer {
            if server.trim().is_empty() {
                return Err("An mcp_server consumer names its server".into());
            }
        }
        Ok(())
    }

    pub fn field_names(&self) -> Vec<String> {
        self.fields.iter().map(|field| field.name.clone()).collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpOrigin {
    pub scheme: String,
    pub host: String,
    pub port: u16,
}

impl HttpOrigin {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let url = url::Url::parse(raw.trim())
            .map_err(|_| format!("`{raw}` is not an origin like http://host:9000"))?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err(format!(
                "`{raw}` names a user; an audience is an origin only"
            ));
        }
        if !matches!(url.path(), "" | "/") || url.query().is_some() || url.fragment().is_some() {
            return Err(format!(
                "`{raw}` has a path, query or fragment; an audience is an origin only"
            ));
        }
        Self::of(&url)
    }

    pub fn of_url(raw: &str) -> Result<Self, String> {
        let url = url::Url::parse(raw.trim()).map_err(|_| format!("`{raw}` is not a URL"))?;
        Self::of(&url)
    }

    fn of(url: &url::Url) -> Result<Self, String> {
        let scheme = url.scheme().to_ascii_lowercase();
        if scheme != "http" && scheme != "https" {
            return Err(format!("`{url}` is not http or https"));
        }
        let host = url
            .host_str()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| format!("`{url}` names no host"))?
            .to_ascii_lowercase();
        let port = url
            .port_or_known_default()
            .ok_or_else(|| format!("`{url}` names no port"))?;
        Ok(Self { scheme, host, port })
    }

    pub fn is_cleartext(&self) -> bool {
        self.scheme == "http"
    }
}

impl fmt::Display for HttpOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}:{}", self.scheme, self.host, self.port)
    }
}

pub fn canonical_audience(raw: &str) -> Result<String, String> {
    HttpOrigin::parse(raw).map(|origin| origin.to_string())
}

fn value_shaped(value: &Value, own_key: &str, import_map: bool) -> bool {
    match value {
        Value::Object(map) => map.iter().any(|(key, child)| {
            if import_map {
                return !child.is_string();
            }
            VALUE_KEYS.contains(&crate::adjustment::fold(key).as_str())
                || value_shaped(child, key, own_key == "suggestedImport" && key == "map")
        }),
        Value::Array(items) => items.iter().any(|item| value_shaped(item, own_key, false)),
        _ => false,
    }
}

pub fn lift_filing(payload: &mut Value) -> Result<Vec<Adjustment>, String> {
    if payload.get("kind").and_then(Value::as_str) != Some(KIND) {
        return Ok(Vec::new());
    }
    if value_shaped(payload, "payload", false) {
        return Err(VALUE_SHAPED_REFUSAL.to_string());
    }
    let Some(filing) = payload.as_object_mut() else {
        return Ok(Vec::new());
    };
    let mut adjustments = Vec::new();
    let mut target = match filing.remove("target") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(target)) => target,
        Some(other) => {
            return Err(format!(
                "secret_slot takes its slot as `slot` beside kind, not a target {other}"
            ))
        }
    };
    for key in TARGET_KEYS {
        if let Some(value) = filing.remove(*key) {
            if target.get(*key).is_some_and(|given| *given != value) {
                return Err(format!(
                    "`{key}` and `target.{key}` differ; give `{key}` once, beside kind"
                ));
            }
            target.insert((*key).to_string(), value);
        }
    }
    let flat: Vec<&str> = SPEC_KEYS
        .iter()
        .copied()
        .filter(|key| filing.contains_key(*key))
        .collect();
    if !flat.is_empty() {
        let slot = target
            .entry("slot")
            .or_insert_with(|| Value::Object(Map::new()));
        let Some(slot) = slot.as_object_mut() else {
            return Err("`slot` is an object naming the slot and its fields".into());
        };
        for key in &flat {
            let value = filing.remove(*key).unwrap_or(Value::Null);
            if slot.get(*key).is_some_and(|given| *given != value) {
                return Err(format!(
                    "`{key}` and `slot.{key}` differ; give `{key}` once, inside `slot`"
                ));
            }
            slot.insert((*key).to_string(), value);
        }
        adjustments.push(Adjustment::new(
            "payload",
            format!(
                "{} beside kind",
                flat.iter()
                    .map(|key| format!("`{key}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            "the same keys inside `slot`",
            LIFTED_SPEC,
        ));
    }
    if let Some(slot) = target.get_mut("slot").and_then(Value::as_object_mut) {
        if let Some(Value::Array(fields)) = slot.get_mut("fields") {
            let bare: Vec<String> = fields
                .iter()
                .filter_map(|field| field.as_str().map(str::to_string))
                .collect();
            if !bare.is_empty() {
                for field in fields.iter_mut() {
                    if let Some(name) = field.as_str().map(str::to_string) {
                        *field = serde_json::json!({"name": name, "label": name});
                    }
                }
                adjustments.push(Adjustment::new(
                    "payload.slot.fields",
                    bare.iter()
                        .map(|name| format!("`{name}`"))
                        .collect::<Vec<_>>()
                        .join(", "),
                    "`{name, label: name}`",
                    BARE_FIELD,
                ));
            }
        }
        if !slot.contains_key("scope") {
            slot.insert("scope".into(), Value::String("workspace".into()));
            adjustments.push(Adjustment::new(
                "payload.slot.scope",
                "omitted",
                "`\"workspace\"`",
                DEFAULT_SCOPE,
            ));
        }
    }
    filing.insert("target".into(), Value::Object(target));
    Ok(adjustments)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn filing() -> Value {
        json!({
            "kind": "secret_slot",
            "rationale": "Storage backend needs the bglab S3 keys",
            "slot": {
                "name": "s3.cairn", "scope": "workspace", "label": "bglab S3 (cairn bucket)",
                "fields": [
                    {"name": "accessKeyId", "label": "Access key ID"},
                    {"name": "secretAccessKey", "label": "Secret access key"}
                ],
                "consumer": {"kind": "storage_backend"},
                "audience": "http://s3.bglab.lan:9000"
            },
            "suggestedImport": {
                "path": "~/.config/bglab/s3-cairn.env",
                "map": {"accessKeyId": "AWS_ACCESS_KEY_ID", "secretAccessKey": "AWS_SECRET_ACCESS_KEY"}
            },
            "rotate": false
        })
    }

    fn target(payload: &Value) -> SecretSlotTarget {
        serde_json::from_value(payload["target"].clone()).unwrap()
    }

    #[test]
    fn the_canonical_filing_needs_no_adjustment() {
        let mut payload = filing();
        assert!(lift_filing(&mut payload).unwrap().is_empty());
        let target = target(&payload);
        assert_eq!(target.slot.name, "s3.cairn");
        assert_eq!(target.slot.scope, SlotScope::Workspace);
        assert!(target.slot.validate().is_ok());
        assert!(payload.get("slot").is_none());
    }

    #[test]
    fn each_forgiving_shape_is_one_adjusted_line() {
        let mut payload = filing();
        payload["slot"]["fields"] = json!(["accessKeyId", "secretAccessKey"]);
        let adjusted = lift_filing(&mut payload).unwrap();
        assert_eq!(adjusted.len(), 1, "{adjusted:?}");
        assert_eq!(
            target(&payload).slot.fields[0],
            SlotField {
                name: "accessKeyId".into(),
                label: "accessKeyId".into(),
                optional: false,
            }
        );
        let mut payload = filing();
        payload["slot"].as_object_mut().unwrap().remove("scope");
        let adjusted = lift_filing(&mut payload).unwrap();
        assert_eq!(adjusted.len(), 1, "{adjusted:?}");
        assert_eq!(target(&payload).slot.scope, SlotScope::Workspace);
        let mut payload = filing();
        let slot = payload.as_object_mut().unwrap().remove("slot").unwrap();
        for (key, value) in slot.as_object().unwrap() {
            payload[key] = value.clone();
        }
        let adjusted = lift_filing(&mut payload).unwrap();
        assert_eq!(adjusted.len(), 1, "{adjusted:?}");
        assert!(adjusted[0].to_string().starts_with("Adjusted: `payload`"));
        assert_eq!(
            target(&payload).slot,
            target(&{
                let mut canonical = filing();
                lift_filing(&mut canonical).unwrap();
                canonical
            })
            .slot
        );
    }

    #[test]
    fn a_flat_key_that_disagrees_with_slot_is_refused() {
        let mut payload = filing();
        payload["name"] = json!("other");
        assert!(lift_filing(&mut payload).unwrap_err().contains("differ"));
    }

    #[test]
    fn value_shaped_filings_are_refused_with_the_one_sentence() {
        for (path, key) in [
            (vec![], "value"),
            (vec![], "secret"),
            (vec!["slot"], "password"),
            (vec!["slot"], "Token"),
            (vec!["slot", "consumer"], "token"),
        ] {
            let mut payload = filing();
            let mut at = &mut payload;
            for part in &path {
                at = &mut at[*part];
            }
            at[key] = json!("AKIA-something");
            assert_eq!(
                lift_filing(&mut payload).unwrap_err(),
                VALUE_SHAPED_REFUSAL,
                "{path:?} {key}"
            );
        }
        let mut payload = filing();
        payload["slot"]["fields"][0]["value"] = json!("AKIA");
        assert_eq!(lift_filing(&mut payload).unwrap_err(), VALUE_SHAPED_REFUSAL);
        let mut payload = filing();
        payload["slot"]["fields"] = json!([{"name": "token", "label": "Token"}]);
        payload["suggestedImport"]["map"] = json!({"token": "GITEA_TOKEN"});
        assert!(lift_filing(&mut payload).is_ok());
        let mut payload = filing();
        payload["suggestedImport"]["map"] = json!({"token": {"value": "x"}});
        assert_eq!(lift_filing(&mut payload).unwrap_err(), VALUE_SHAPED_REFUSAL);
    }

    #[test]
    fn another_kind_is_untouched() {
        let mut payload = json!({"kind": "rebuild", "rationale": "x", "value": 1});
        let before = payload.clone();
        assert!(lift_filing(&mut payload).unwrap().is_empty());
        assert_eq!(payload, before);
    }

    #[test]
    fn scope_round_trips_both_shapes() {
        let project: SlotScope = serde_json::from_value(json!({"project": "p1"})).unwrap();
        assert_eq!(
            project,
            SlotScope::Project {
                project_id: "p1".into()
            }
        );
        assert_eq!(
            serde_json::to_value(&project).unwrap(),
            json!({"project": "p1"})
        );
        assert_eq!(project.key(), "project:p1");
        assert_eq!(
            serde_json::to_value(SlotScope::Workspace).unwrap(),
            json!("workspace")
        );
        assert!(serde_json::from_value::<SlotScope>(json!("global")).is_err());
        assert!(serde_json::from_value::<SlotScope>(json!({"project": ""})).is_err());
    }

    #[test]
    fn names_follow_the_grammar() {
        for good in ["s3.cairn", "github", "a.b-c.d1.e"] {
            assert!(valid_slot_name(good), "{good}");
        }
        for bad in [
            "",
            "S3.cairn",
            "3s",
            "a.b.c.d.e",
            "a..b",
            "a_b",
            &"a".repeat(33),
        ] {
            assert!(!valid_slot_name(bad), "{bad}");
        }
        assert!(valid_field_name("secretAccessKey"));
        assert!(valid_field_name("session_token"));
        assert!(!valid_field_name("1key"));
        assert!(!valid_field_name("a-b"));
        assert!(valid_slot_ref(&format!(
            "secret-store/sl_{}",
            "0a".repeat(16)
        )));
        assert!(!valid_slot_ref(&format!(
            "secret-store/sl_{}",
            "0A".repeat(16)
        )));
        assert!(!valid_slot_ref("secret-store/sl_0a"));
    }

    #[test]
    fn a_spec_is_validated_by_shape() {
        let mut payload = filing();
        lift_filing(&mut payload).unwrap();
        let spec = target(&payload).slot;
        let mut many = spec.clone();
        many.fields = (0..9)
            .map(|i| SlotField {
                name: format!("f{i}"),
                label: "F".into(),
                optional: false,
            })
            .collect();
        assert!(many.validate().is_err());
        let mut twice = spec.clone();
        twice.fields.push(twice.fields[0].clone());
        assert!(twice.validate().unwrap_err().contains("twice"));
        let mut unlabeled = spec;
        unlabeled.label = " ".into();
        assert!(unlabeled.validate().is_err());
    }

    #[test]
    fn origins_are_canonical_and_exact() {
        let origin = HttpOrigin::parse("HTTP://S3.BGLab.lan:9000/").unwrap();
        assert_eq!(origin.to_string(), "http://s3.bglab.lan:9000");
        assert!(origin.is_cleartext());
        assert_eq!(
            canonical_audience("https://example.com").unwrap(),
            "https://example.com:443"
        );
        for bad in [
            "http://user:pw@host:9000",
            "http://host:9000/bucket",
            "http://host:9000?x=1",
            "http://host:9000#f",
            "ftp://host",
            "host:9000",
        ] {
            assert!(HttpOrigin::parse(bad).is_err(), "{bad}");
        }
        assert_ne!(
            HttpOrigin::parse("http://host:9000").unwrap(),
            HttpOrigin::parse("http://host:9001").unwrap()
        );
        assert_ne!(
            HttpOrigin::parse("http://host:443").unwrap(),
            HttpOrigin::parse("https://host:443").unwrap()
        );
        assert_eq!(
            HttpOrigin::of_url("http://host:9000/bucket/key?x=1").unwrap(),
            HttpOrigin::parse("http://host:9000").unwrap()
        );
    }

    #[test]
    fn the_prompt_names_slot_fields_consumer_audience_and_path() {
        let binding = SecretSlotBinding {
            scope: SlotScope::Workspace,
            consumer: SlotConsumerSpec::StorageBackend,
            audience: Some("http://s3.bglab.lan:9000".into()),
        };
        assert_eq!(
            prompt_reason("s3.cairn", 2, &binding, Some("~/.config/bglab/s3-cairn.env")),
            "store secret \"s3.cairn\" (2 fields) for storage backend at http://s3.bglab.lan:9000 from ~/.config/bglab/s3-cairn.env"
        );
        let stdio = SecretSlotBinding {
            scope: SlotScope::Workspace,
            consumer: SlotConsumerSpec::McpServer {
                server: "linear".into(),
            },
            audience: None,
        };
        assert_eq!(
            prompt_reason("linear", 1, &stdio, None),
            "store secret \"linear\" (1 field) for MCP server linear with no audience"
        );
    }
}
