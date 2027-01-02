use cairn_common::requests::ThenList;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use super::repo_paths::{validate_repo_glob, validate_repo_relative};

pub const APPROVED_COMMAND_MAX_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandSpec {
    pub label: String,
    pub consequence: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, ApprovedCommandParam>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<ApprovedCommandExecutor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lands: Option<ApprovedCommandLands>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub then: Option<ThenList<ApprovedCommandThen>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<ApprovedCommandAction>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandExecutor {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_toolchains: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum ApprovedCommandParam {
    ReleaseVersion { current: VersionSource },
    Choice { values: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VersionSource {
    pub path: String,
    pub json_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandLands {
    pub paths: Vec<String>,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ThenRepr", into = "ThenRepr")]
pub enum ApprovedCommandThen {
    Rebuild,
    Publish(ApprovedCommandPublish),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "PublishEntry", into = "PublishEntry")]
pub enum ApprovedCommandAction {
    Publish(ApprovedCommandPublish),
}

// WHY: serde_yaml reads an externally tagged enum only from a `!publish` tag,
// and the declaration is written as a map.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishEntry {
    publish: ApprovedCommandPublish,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum ThenRepr {
    Word(String),
    Publish(PublishEntry),
}

impl TryFrom<ThenRepr> for ApprovedCommandThen {
    type Error = String;
    fn try_from(repr: ThenRepr) -> Result<Self, String> {
        match repr {
            ThenRepr::Word(word) if word == "rebuild" => Ok(Self::Rebuild),
            ThenRepr::Word(word) => Err(format!(
                "`then` names `{word}`; it chains `rebuild` or `{{publish: {{kind, version}}}}`"
            )),
            ThenRepr::Publish(entry) => Ok(Self::Publish(entry.publish)),
        }
    }
}

impl From<ApprovedCommandThen> for ThenRepr {
    fn from(then: ApprovedCommandThen) -> Self {
        match then {
            ApprovedCommandThen::Rebuild => Self::Word("rebuild".into()),
            ApprovedCommandThen::Publish(publish) => Self::Publish(PublishEntry { publish }),
        }
    }
}

impl From<PublishEntry> for ApprovedCommandAction {
    fn from(entry: PublishEntry) -> Self {
        Self::Publish(entry.publish)
    }
}

impl From<ApprovedCommandAction> for PublishEntry {
    fn from(action: ApprovedCommandAction) -> Self {
        match action {
            ApprovedCommandAction::Publish(publish) => Self { publish },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandPublish {
    pub kind: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rehearsal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

pub const PUBLISH_CHANNELS: &[&str] = &["stable", "dev"];

pub const APPROVED_PUBLISH_KINDS: &[&str] = &["desktopRelease"];

pub const REHEARSE_MAIN: &str = "main";

impl ApprovedCommandSpec {
    pub fn placeholders(text: &str) -> Vec<String> {
        scan_placeholders(text).0
    }

    fn validate(&self) -> Result<(), String> {
        if self.label.trim().is_empty() {
            return Err("`label` is blank".into());
        }
        if self.consequence.trim().is_empty() {
            return Err("`consequence` is blank".into());
        }
        for (name, param) in &self.params {
            if !is_param_name(name) {
                return Err(format!(
                    "param `{name}` is not a name like `version` (a lowercase letter, then letters, digits or `_`)"
                ));
            }
            param
                .validate()
                .map_err(|error| format!("params.{name}: {error}"))?;
        }
        if let Some(ApprovedCommandAction::Publish(publish)) = &self.action {
            let present: Vec<&str> = [
                (!self.command.is_empty(), "`command`"),
                (self.lands.is_some(), "`lands`"),
                (self.executor.is_some(), "`executor`"),
            ]
            .into_iter()
            .filter_map(|(present, key)| present.then_some(key))
            .collect();
            if !present.is_empty() {
                return Err(format!(
                    "`action` runs no command on a machine, so it takes no {}",
                    present.join(", ")
                ));
            }
            self.check_publish("action.publish", publish, true)?;
            self.check_placeholders("consequence", &self.consequence)?;
            if self.then.is_some() {
                return Err(
                    "`then` follows a landing, and this command declares no `lands`".into(),
                );
            }
            return Ok(());
        }
        if self.command.trim().is_empty() {
            return Err("`command` is blank; declare a `command` or an `action`".into());
        }
        if self.command.len() > APPROVED_COMMAND_MAX_BYTES {
            return Err(format!(
                "`command` is {} bytes, over the {APPROVED_COMMAND_MAX_BYTES}-byte limit",
                self.command.len()
            ));
        }
        if self.command.contains('\0') {
            return Err("`command` contains a NUL byte".into());
        }
        self.check_placeholders("command", &self.command)?;
        self.check_placeholders("consequence", &self.consequence)?;
        if let Some(timeout) = self.timeout {
            let ceiling = u64::from(cairn_common::run_contract::RUN_BATCH_CEILING_MS);
            if timeout == 0 {
                return Err("`timeout` is a positive number of seconds".into());
            }
            if timeout.checked_mul(1_000).is_none_or(|ms| ms > ceiling) {
                return Err(format!(
                    "`timeout` of {timeout} s is past the {} s batch ceiling",
                    ceiling / 1_000
                ));
            }
        }
        if let Some(lands) = &self.lands {
            if lands.paths.is_empty() {
                return Err("`lands.paths` names no paths".into());
            }
            for path in &lands.paths {
                validate_repo_glob(path).map_err(|error| format!("lands.paths: {error}"))?;
            }
            if lands.message.trim().is_empty() {
                return Err("`lands.message` is blank".into());
            }
            self.check_placeholders("lands.message", &lands.message)?;
        } else if self.then.is_some() {
            return Err("`then` follows a landing, and this command declares no `lands`".into());
        }
        if let Some(then) = &self.then {
            if then.0.is_empty() {
                return Err("`then` is an empty list; omit it to chain nothing".into());
            }
            let mut rebuilds = 0;
            let mut kinds: Vec<&str> = Vec::new();
            for (index, next) in then.0.iter().enumerate() {
                match next {
                    ApprovedCommandThen::Rebuild => rebuilds += 1,
                    ApprovedCommandThen::Publish(publish) => {
                        self.check_publish(&format!("then[{index}].publish"), publish, false)?;
                        if kinds.contains(&publish.kind.as_str()) {
                            return Err(format!("`then` publishes {} twice", publish.kind));
                        }
                        kinds.push(&publish.kind);
                    }
                }
            }
            if rebuilds > 1 {
                return Err("`then` names `rebuild` twice".into());
            }
        }
        Ok(())
    }

    fn check_publish(
        &self,
        field: &str,
        publish: &ApprovedCommandPublish,
        is_action: bool,
    ) -> Result<(), String> {
        if !APPROVED_PUBLISH_KINDS.contains(&publish.kind.as_str()) {
            return Err(format!(
                "`{field}.kind` must be {}, not `{}`",
                APPROVED_PUBLISH_KINDS.join(" or "),
                publish.kind
            ));
        }
        if publish.version.trim().is_empty() {
            return Err(format!("`{field}.version` is blank"));
        }
        if let Some(channel) = publish.channel.as_deref() {
            if !PUBLISH_CHANNELS.contains(&channel) {
                return Err(format!(
                    "`{field}.channel` must be {}, not `{channel}`",
                    PUBLISH_CHANNELS.join(" or ")
                ));
            }
            if channel == "dev" {
                if !is_action {
                    return Err(format!(
                        "`{field}.channel` is `dev`, which only an `action` takes: a dev release publishes the approved main snapshot, not a commit a `then` landed"
                    ));
                }
                if publish.version != REHEARSE_MAIN {
                    return Err(format!(
                        "`{field}.channel` is `dev`, so `{field}.version` must be `{REHEARSE_MAIN}`: a dev release's version is derived from the snapshot, never declared"
                    ));
                }
                return Ok(());
            }
        }
        if publish.version == REHEARSE_MAIN {
            if !is_action {
                return Err(format!(
                    "`{field}.version` is `{REHEARSE_MAIN}`, which only a rehearsal `action` takes; a `then` publishes the commit it landed, so it names X.Y.Z"
                ));
            }
            if !publish.rehearsal {
                return Err(format!(
                    "`{field}.version` is `{REHEARSE_MAIN}`, which rehearses the approved main snapshot and so requires `rehearsal: true`; a release names X.Y.Z"
                ));
            }
            return Ok(());
        }
        self.check_placeholders(&format!("{field}.version"), &publish.version)
    }

    fn check_placeholders(&self, field: &str, text: &str) -> Result<(), String> {
        let (names, unclosed) = scan_placeholders(text);
        if let Some(error) = unclosed {
            return Err(format!("`{field}`: {error}"));
        }
        for name in names {
            if !self.params.contains_key(&name) {
                return Err(format!(
                    "`{field}` names `{{{name}}}`, which is not a declared param"
                ));
            }
        }
        Ok(())
    }
}

impl ApprovedCommandParam {
    fn validate(&self) -> Result<(), String> {
        match self {
            Self::ReleaseVersion { current } => {
                validate_repo_relative(&current.path)
                    .map_err(|error| format!("current.path: {error}"))?;
                if current.json_key.trim().is_empty() {
                    return Err("`current.jsonKey` is blank".into());
                }
                Ok(())
            }
            Self::Choice { values } => {
                if values.is_empty() {
                    return Err("a `choice` offers at least one value".into());
                }
                for value in values {
                    let plain = !value.is_empty()
                        && value
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
                    if !plain {
                        return Err(format!(
                            "choice value `{value}` is not made of letters, digits, `.`, `_` and `-`"
                        ));
                    }
                }
                Ok(())
            }
        }
    }
}

fn scan_placeholders(text: &str) -> (Vec<String>, Option<String>) {
    let mut names: Vec<String> = Vec::new();
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            return (
                names,
                Some(format!(
                    "`{}` opens a placeholder it never closes",
                    &rest[open..]
                )),
            );
        };
        let name = &after[..close];
        if !names.iter().any(|seen| seen == name) {
            names.push(name.to_string());
        }
        rest = &after[close + 1..];
    }
    (names, None)
}

fn is_approved_command_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

fn is_param_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub fn validate_approved_commands(
    map: &BTreeMap<String, ApprovedCommandSpec>,
) -> Result<(), String> {
    for (name, spec) in map {
        if !is_approved_command_name(name) {
            return Err(format!(
                "approvedCommands.{name}: `{name}` is not a name like `bump` (a lowercase letter, then lowercase letters, digits or `-`)"
            ));
        }
        spec.validate()
            .map_err(|error| format!("approvedCommands.{name}: {error}"))?;
    }
    Ok(())
}
