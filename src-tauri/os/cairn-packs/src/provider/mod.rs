pub mod binding;
pub mod http;

use std::collections::BTreeSet;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::mcp::{McpVarKind, McpVarSetup};
use crate::provider_options::{Choice, OptionControl, ProviderOption};

// WHY: these must match the web relay route `oauth/:relay/callback` (web/src/App.tsx).
pub const OAUTH_RELAY_PREFIX: &str = "https://cairn.computer/oauth/";
pub const OAUTH_RELAY_SUFFIX: &str = "/callback";

pub const PROVIDERS_DIR: &str = "providers";
pub const CREDENTIALS_DIR: &str = "credentials";
pub const NOT_SUPPORTED_YET: &str = "not supported yet";
pub const RESERVED_CREDENTIAL_OWNER: &str = "workspace";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Slot {
    WebSearch,
    WebFetch,
    Pdf,
}

impl Slot {
    pub const ALL: [Slot; 3] = [Slot::WebSearch, Slot::WebFetch, Slot::Pdf];

    pub fn as_str(self) -> &'static str {
        match self {
            Slot::WebSearch => "web-search",
            Slot::WebFetch => "web-fetch",
            Slot::Pdf => "pdf",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Slot::ALL.into_iter().find(|slot| slot.as_str() == value)
    }

    pub fn noun(self) -> &'static str {
        match self {
            Slot::WebSearch => "web-search",
            Slot::WebFetch => "web-fetch",
            Slot::Pdf => "PDF",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialDecl {
    pub name: String,
    pub label: String,
    #[serde(flatten)]
    pub kind: CredentialKind,
    pub hosts: Vec<String>,
    pub accessors: Vec<Slot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<McpVarSetup>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum CredentialKind {
    Secret {
        var: String,
    },
    #[serde(rename = "oauth")]
    OAuth {
        #[serde(skip_serializing_if = "Option::is_none")]
        var: Option<String>,
        oauth: OAuthDecl,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthDecl {
    pub authorize: String,
    pub token: String,
    pub client_id: String,
    pub scopes: Vec<String>,
    pub redirect: OAuthRedirect,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum OAuthRedirect {
    Relay(String),
    Loopback,
}

impl OAuthRedirect {
    pub fn relay(&self) -> Option<&str> {
        match self {
            OAuthRedirect::Relay(relay) => Some(relay),
            OAuthRedirect::Loopback => None,
        }
    }

    pub fn relay_uri(&self) -> Option<String> {
        self.relay()
            .map(|relay| format!("{OAUTH_RELAY_PREFIX}{relay}{OAUTH_RELAY_SUFFIX}"))
    }
}

impl CredentialDecl {
    pub fn var(&self) -> Option<&str> {
        match &self.kind {
            CredentialKind::Secret { var } => Some(var),
            CredentialKind::OAuth { var, .. } => var.as_deref(),
        }
    }

    pub fn oauth(&self) -> Option<&OAuthDecl> {
        match &self.kind {
            CredentialKind::Secret { .. } => None,
            CredentialKind::OAuth { oauth, .. } => Some(oauth),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResultCount {
    pub key: String,
    pub min: usize,
    pub max: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProviderDecl {
    pub slot: Slot,
    pub label: String,
    pub credential: Option<String>,
    pub options: Vec<ProviderOption>,
    pub result_count: Option<ResultCount>,
    pub adapter: Adapter,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Adapter {
    Http(http::HttpAdapter),
    Mcp(binding::McpBinding),
}

impl ProviderDecl {
    pub fn http(&self) -> Option<&http::HttpAdapter> {
        match &self.adapter {
            Adapter::Http(adapter) => Some(adapter),
            Adapter::Mcp(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PackProvider {
    pub pack: String,
    pub provider: ProviderDecl,
    pub credential: Option<CredentialDecl>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialFile {
    label: String,
    kind: String,
    #[serde(default)]
    var: Option<String>,
    hosts: Vec<String>,
    accessors: Vec<String>,
    #[serde(default)]
    setup: Option<McpVarSetup>,
    #[serde(default)]
    oauth: Option<OAuthFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct OAuthFile {
    authorize: String,
    token: String,
    client_id: String,
    scopes: Vec<String>,
    redirect: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderFile {
    label: String,
    provides: String,
    #[serde(default)]
    credential: Option<String>,
    #[serde(default)]
    options: Vec<OptionFile>,
    adapter: serde_yaml::Mapping,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum OptionRole {
    #[serde(rename = "count")]
    Count,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionFile {
    key: String,
    role: Option<OptionRole>,
    label: String,
    #[serde(default)]
    select: Option<serde_yaml::Value>,
    #[serde(default)]
    number: Option<NumberFile>,
    #[serde(default)]
    text: Option<TextFile>,
    #[serde(default, rename = "bool")]
    boolean: Option<serde_yaml::Value>,
    #[serde(default)]
    default: Option<serde_yaml::Value>,
    #[serde(default)]
    required: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SelectFromFile {
    from: serde_yaml::Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NumberFile {
    min: f64,
    max: f64,
    #[serde(default)]
    integer: bool,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct TextFile {
    #[serde(default)]
    placeholder: String,
}

fn file_stem(path: &Path) -> Option<String> {
    (path.extension().and_then(|e| e.to_str()) == Some("yaml"))
        .then(|| {
            path.file_stem()
                .and_then(|s| s.to_str())
                .map(str::to_string)
        })
        .flatten()
}

fn is_env_name(var: &str) -> bool {
    let mut chars = var.chars();
    chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

fn is_host(host: &str) -> bool {
    !host.is_empty()
        && host == host.to_ascii_lowercase()
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-')
        && !host.starts_with('.')
        && !host.ends_with('.')
}

fn oauth_endpoint(field: &str, url: &str) -> Result<String, String> {
    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| format!("`oauth.{field}` must start with `https://`, not `{url}`"))?;
    let host = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    if url.contains("${") || !is_host(host) {
        return Err(format!(
            "`oauth.{field}` must name a literal lowercase host, not `{url}`"
        ));
    }
    Ok(url.to_string())
}

fn parse_oauth(file: OAuthFile) -> Result<OAuthDecl, String> {
    let authorize = oauth_endpoint("authorize", &file.authorize)?;
    let token = oauth_endpoint("token", &file.token)?;
    let client_id = file.client_id.trim();
    if client_id.is_empty() || client_id.contains("${") {
        return Err("`oauth.clientId` must be a literal, pre-registered client id".to_string());
    }
    if file.scopes.is_empty() {
        return Err("`oauth.scopes` must name at least one scope".to_string());
    }
    if let Some(bad) = file
        .scopes
        .iter()
        .find(|scope| scope.is_empty() || scope.contains(char::is_whitespace))
    {
        return Err(format!("`oauth.scopes` entry `{bad}` is not one scope"));
    }
    let redirect = if file.redirect == "loopback" {
        OAuthRedirect::Loopback
    } else {
        let relay = file
            .redirect
            .strip_prefix(OAUTH_RELAY_PREFIX)
            .and_then(|rest| rest.strip_suffix(OAUTH_RELAY_SUFFIX))
            .filter(|relay| {
                !relay.is_empty()
                    && relay
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
            })
            .ok_or_else(|| {
                format!(
                    "`oauth.redirect` must be `loopback` or \
                     `{OAUTH_RELAY_PREFIX}<relay>{OAUTH_RELAY_SUFFIX}`, not `{}`",
                    file.redirect
                )
            })?;
        OAuthRedirect::Relay(relay.to_string())
    };
    Ok(OAuthDecl {
        authorize,
        token,
        client_id: client_id.to_string(),
        scopes: file.scopes,
        redirect,
    })
}

pub fn parse_credential(name: &str, text: &str) -> Result<CredentialDecl, String> {
    let file: CredentialFile = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    if let Some(var) = file.var.as_deref().filter(|var| !is_env_name(var)) {
        return Err(format!(
            "`var` must be an env-style name such as `API_KEY`, not `{var}`"
        ));
    }
    let kind = match file.kind.as_str() {
        "secret" => {
            if file.oauth.is_some() {
                return Err("a `secret` credential takes no `oauth` block".to_string());
            }
            CredentialKind::Secret {
                var: file
                    .var
                    .ok_or_else(|| "a `secret` credential needs `var`".to_string())?,
            }
        }
        "oauth" => {
            let oauth = file.oauth.ok_or_else(|| {
                "an `oauth` credential needs an `oauth` block \
                 (authorize, token, clientId, scopes, redirect)"
                    .to_string()
            })?;
            CredentialKind::OAuth {
                var: file.var,
                oauth: parse_oauth(oauth)?,
            }
        }
        other => return Err(format!("unknown credential kind `{other}` (secret, oauth)")),
    };
    if file.hosts.is_empty() {
        return Err("`hosts` must name at least one host".to_string());
    }
    if let Some(bad) = file.hosts.iter().find(|host| !is_host(host)) {
        return Err(format!(
            "`hosts` entry `{bad}` is not a lowercase host name (no scheme, port, path or wildcard)"
        ));
    }
    let mut accessors = Vec::new();
    for accessor in &file.accessors {
        match accessor.split_once(':') {
            Some(("provider", slot)) => match Slot::parse(slot) {
                Some(slot) => accessors.push(slot),
                None => return Err(format!("accessor `{accessor}` names an unknown slot")),
            },
            Some(("tool", _)) => {
                return Err(format!("accessor `{accessor}` is {NOT_SUPPORTED_YET}"))
            }
            None if accessor == "run" => {
                return Err(format!("accessor `run` is {NOT_SUPPORTED_YET}"))
            }
            _ => return Err(format!("unknown accessor `{accessor}` (provider:<slot>)")),
        }
    }
    if accessors.is_empty() {
        return Err("`accessors` must name at least one provider".to_string());
    }
    if let Some(setup) = &file.setup {
        if setup.kind != McpVarKind::Secret {
            return Err("a credential's `setup.kind` can only be `secret`".to_string());
        }
    }
    Ok(CredentialDecl {
        name: name.to_string(),
        label: file.label,
        kind,
        hosts: file.hosts,
        accessors,
        setup: file.setup,
    })
}

type OptionCredential<'a> = Option<Result<&'a CredentialDecl, String>>;

fn parse_option(
    slot: Slot,
    credential: &OptionCredential<'_>,
    option: OptionFile,
) -> Result<ProviderOption, String> {
    let key = option.key;
    if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(format!("option key `{key}` must be letters, digits or `_`"));
    }
    let forms = [
        option.select.is_some(),
        option.number.is_some(),
        option.text.is_some(),
        option.boolean.is_some(),
    ];
    if forms.iter().filter(|form| **form).count() != 1 {
        return Err(format!(
            "option `{key}` must declare exactly one of `select`, `number`, `text`, `bool`"
        ));
    }
    let (from, choices) = match option.select {
        Some(select @ serde_yaml::Value::Mapping(_)) => (
            Some(
                serde_yaml::from_value::<SelectFromFile>(select)
                    .map_err(|e| format!("option `{key}`'s `select`: {e}"))?
                    .from,
            ),
            None,
        ),
        Some(list) => (
            None,
            Some(
                serde_yaml::from_value::<Vec<(String, String)>>(list).map_err(|e| {
                    format!(
                        "option `{key}`'s `select` must be `[[value, label], …]` or \
                         `{{from: …}}`: {e}"
                    )
                })?,
            ),
        ),
        None => (None, None),
    };
    if option.required && option.text.is_none() && from.is_none() {
        return Err(format!(
            "option `{key}`: only a `text` option or a `select.from` can be `required`"
        ));
    }
    let default = option.default;
    let control = if let Some(from) = from {
        if default.is_some() {
            return Err(format!(
                "option `{key}`: a `select.from` has no `default`; its choices are only known once fetched"
            ));
        }
        let credential = match credential {
            None => {
                return Err(format!(
                    "option `{key}`: a `select.from` request sends the provider's credential, \
                     and this provider names no `credential:`"
                ))
            }
            Some(Err(error)) => return Err(error.clone()),
            Some(Ok(credential)) => credential,
        };
        OptionControl::DynamicSelect {
            from: Box::new(
                http::parse_choice_source(slot, credential, from)
                    .map_err(|e| format!("option `{key}`: {e}"))?,
            ),
        }
    } else if let Some(choices) = choices {
        if choices.is_empty() {
            return Err(format!("option `{key}` has no choices"));
        }
        let default = match default.as_ref() {
            Some(value) => value
                .as_str()
                .ok_or_else(|| format!("option `{key}`'s default must be one of its choices"))?
                .to_string(),
            None => choices[0].0.clone(),
        };
        if !choices.iter().any(|(value, _)| *value == default) {
            return Err(format!(
                "option `{key}`'s default `{default}` is not one of its choices"
            ));
        }
        OptionControl::Select {
            choices: choices
                .into_iter()
                .map(|(value, label)| Choice { value, label })
                .collect(),
            default,
        }
    } else if let Some(number) = option.number {
        let default = default
            .as_ref()
            .and_then(serde_yaml::Value::as_f64)
            .ok_or_else(|| format!("option `{key}` needs a numeric `default`"))?;
        if number.min > number.max || default < number.min || default > number.max {
            return Err(format!(
                "option `{key}`'s default {default} is outside {}..={}",
                number.min, number.max
            ));
        }
        if number.integer
            && [number.min, number.max, default]
                .iter()
                .any(|n| n.fract() != 0.0)
        {
            return Err(format!(
                "option `{key}` is an integer but its range or default is not"
            ));
        }
        OptionControl::Number {
            min: number.min,
            max: number.max,
            default,
            integer: number.integer,
        }
    } else if let Some(text) = option.text {
        let default = match default.as_ref() {
            Some(value) => value
                .as_str()
                .ok_or_else(|| format!("option `{key}`'s default must be text"))?
                .to_string(),
            None => String::new(),
        };
        OptionControl::Text {
            default,
            placeholder: text.placeholder,
        }
    } else {
        let default = default
            .as_ref()
            .and_then(serde_yaml::Value::as_bool)
            .ok_or_else(|| format!("option `{key}` needs a boolean `default`"))?;
        OptionControl::Bool { default }
    };
    Ok(ProviderOption {
        key,
        label: option.label,
        control,
        required: option.required,
    })
}

fn named_credential<'a>(
    slot: Slot,
    name: Option<&str>,
    credentials: &'a [CredentialDecl],
) -> Result<&'a CredentialDecl, String> {
    let name = name.ok_or_else(|| "an `http` adapter needs `credential:`".to_string())?;
    let credential = credentials
        .iter()
        .find(|credential| credential.name == name)
        .ok_or_else(|| {
            format!("credential `{name}` is not declared in this pack's `credentials/`")
        })?;
    if !credential.accessors.contains(&slot) {
        return Err(format!(
            "credential `{}` does not list `provider:{}` in its `accessors`",
            credential.name,
            slot.as_str()
        ));
    }
    Ok(credential)
}

fn parse_adapter(
    slot: Slot,
    options: &[ProviderOption],
    credential: Option<&str>,
    credentials: &[CredentialDecl],
    servers: &BTreeSet<String>,
    adapter: serde_yaml::Mapping,
) -> Result<Adapter, String> {
    if adapter.len() != 1 {
        return Err("`adapter` must name exactly one form (http, mcp)".to_string());
    }
    let (form, body) = adapter.into_iter().next().expect("one entry");
    match form.as_str() {
        // WHY: the PDF slot runs only an MCP binding (cairn-mcp `handlers::pdf`), so an
        // HTTP adapter would install and never run.
        Some("http") if slot == Slot::Pdf => Err(format!(
            "adapter `http` for `pdf` is {NOT_SUPPORTED_YET}: it serves the `mcp` form"
        )),
        Some("http") => {
            let credential = named_credential(slot, credential, credentials)?;
            http::parse_adapter(slot, options, credential, body).map(Adapter::Http)
        }
        Some("mcp") => {
            if credential.is_some() {
                return Err(
                    "an `mcp` adapter takes no `credential:`; its MCP server's own connection \
                     authenticates it"
                        .to_string(),
                );
            }
            binding::parse(slot, options, servers, body).map(Adapter::Mcp)
        }
        Some(form @ "tool") => Err(format!("adapter `{form}` is {NOT_SUPPORTED_YET}")),
        _ => Err(format!("unknown adapter form {form:?} (http, mcp)")),
    }
}

pub fn pack_mcp_server_names(root: &Path) -> Result<BTreeSet<String>, String> {
    let path = root.join(crate::manifest::PACK_MCP_FILE);
    if !path.is_file() {
        return Ok(BTreeSet::new());
    }
    Ok(crate::mcp::parse_pack_mcp_file(&path)?
        .servers
        .into_keys()
        .collect())
}

pub fn parse_provider(
    stem: &str,
    text: &str,
    credentials: &[CredentialDecl],
    servers: &BTreeSet<String>,
) -> Result<ProviderDecl, String> {
    let file: ProviderFile = serde_yaml::from_str(text).map_err(|e| e.to_string())?;
    let slot = Slot::parse(&file.provides).ok_or_else(|| {
        format!(
            "`provides: {}` is not a slot (web-search, web-fetch, pdf)",
            file.provides
        )
    })?;
    if slot.as_str() != stem {
        return Err(format!(
            "`provides: {}` must match the file name `{stem}.yaml`",
            slot.as_str()
        ));
    }
    let credential = file
        .credential
        .as_deref()
        .map(|name| named_credential(slot, Some(name), credentials));
    let mut keys = BTreeSet::new();
    let mut options = Vec::new();
    let mut result_count = None;
    for option in file.options {
        if let Some(OptionRole::Count) = option.role {
            let number = option.number.as_ref().filter(|number| {
                number.integer
                    && number.min >= 1.0
                    && number.min.fract() == 0.0
                    && number.max.fract() == 0.0
                    && number.min <= number.max
                    && number.max < f64::from(u32::MAX)
            });
            let Some(number) = number.filter(|_| slot == Slot::WebSearch) else {
                return Err("role `count` needs a positive integer web-search option".into());
            };
            if result_count.is_some() {
                return Err("role `count` can only be declared once".into());
            }
            result_count = Some(ResultCount {
                key: option.key.clone(),
                min: number.min as usize,
                max: number.max as usize,
            });
        }
        let option = parse_option(slot, &credential, option)?;
        if !keys.insert(option.key.clone()) {
            return Err(format!("option `{}` is declared twice", option.key));
        }
        options.push(option);
    }
    let adapter = parse_adapter(
        slot,
        &options,
        file.credential.as_deref(),
        credentials,
        servers,
        file.adapter,
    )?;
    Ok(ProviderDecl {
        slot,
        label: file.label,
        credential: file.credential,
        options,
        result_count,
        adapter,
    })
}

pub fn load_pack_credentials(root: &Path, pack_id: &str) -> Result<Vec<CredentialDecl>, String> {
    let mut paths: Vec<_> = match std::fs::read_dir(root.join(CREDENTIALS_DIR)) {
        Ok(entries) => entries.filter_map(|e| e.ok()).map(|e| e.path()).collect(),
        Err(_) => return Ok(Vec::new()),
    };
    paths.sort();
    let mut credentials = Vec::new();
    for path in paths {
        let Some(name) = file_stem(&path) else {
            continue;
        };
        let text = std::fs::read_to_string(&path)
            .map_err(|e| format!("credential `{pack_id}/{name}`: cannot read {path:?}: {e}"))?;
        credentials.push(
            parse_credential(&name, &text)
                .map_err(|e| format!("credential `{pack_id}/{name}`: {e}"))?,
        );
    }
    let mut relays = BTreeSet::new();
    for credential in &credentials {
        if let Some(relay) = credential.oauth().and_then(|oauth| oauth.redirect.relay()) {
            if !relays.insert(relay) {
                return Err(format!(
                    "credential `{pack_id}/{}`: the OAuth relay `{relay}` is claimed by another \
                     credential in this pack",
                    credential.name
                ));
            }
        }
    }
    if !credentials.is_empty() && pack_id == RESERVED_CREDENTIAL_OWNER {
        return Err(format!(
            "pack id `{RESERVED_CREDENTIAL_OWNER}` is reserved for credentials that belong to no pack"
        ));
    }
    Ok(credentials)
}

pub fn relay_holders(config_dir: &Path, relay: &str) -> Vec<(String, CredentialDecl)> {
    crate::lock::installed_packs(config_dir)
        .into_iter()
        .flat_map(|lock| {
            let root = crate::lock::pack_dir(config_dir, &lock.id);
            load_pack_credentials(&root, &lock.id)
                .unwrap_or_default()
                .into_iter()
                .filter(|credential| {
                    credential.oauth().and_then(|oauth| oauth.redirect.relay()) == Some(relay)
                })
                .map(move |credential| (lock.id.clone(), credential))
                .collect::<Vec<_>>()
        })
        .collect()
}

pub fn load_pack_providers(root: &Path, pack_id: &str) -> Result<Vec<PackProvider>, String> {
    let credentials = load_pack_credentials(root, pack_id)?;
    let servers = pack_mcp_server_names(root)?;
    let mut out = Vec::new();
    for slot in Slot::ALL {
        if let Some(provider) = load_one(root, pack_id, slot, &credentials, &servers)? {
            out.push(provider);
        }
    }
    let mut stray: Vec<String> = match std::fs::read_dir(root.join(PROVIDERS_DIR)) {
        Ok(entries) => entries
            .filter_map(|e| e.ok())
            .filter_map(|e| file_stem(&e.path()))
            .filter(|stem| Slot::parse(stem).is_none())
            .collect(),
        Err(_) => Vec::new(),
    };
    stray.sort();
    if let Some(stem) = stray.first() {
        return Err(format!(
            "provider `{pack_id}/{stem}`: `{stem}.yaml` is not a slot (web-search, web-fetch, pdf)"
        ));
    }
    Ok(out)
}

pub fn load_pack_provider(
    root: &Path,
    pack_id: &str,
    slot: Slot,
) -> Result<Option<PackProvider>, String> {
    let credentials = load_pack_credentials(root, pack_id)?;
    load_one(
        root,
        pack_id,
        slot,
        &credentials,
        &pack_mcp_server_names(root)?,
    )
}

fn load_one(
    root: &Path,
    pack_id: &str,
    slot: Slot,
    credentials: &[CredentialDecl],
    servers: &BTreeSet<String>,
) -> Result<Option<PackProvider>, String> {
    let path = root
        .join(PROVIDERS_DIR)
        .join(format!("{}.yaml", slot.as_str()));
    if !path.is_file() {
        return Ok(None);
    }
    let label = format!("provider `{pack_id}/{}`", slot.as_str());
    let text = std::fs::read_to_string(&path)
        .map_err(|e| format!("{label}: cannot read {path:?}: {e}"))?;
    let provider = parse_provider(slot.as_str(), &text, credentials, servers)
        .map_err(|e| format!("{label}: {e}"))?;
    let credential = provider.credential.as_ref().map(|name| {
        credentials
            .iter()
            .find(|credential| &credential.name == name)
            .cloned()
            .expect("parse_provider resolved the credential")
    });
    Ok(Some(PackProvider {
        pack: pack_id.to_string(),
        provider,
        credential,
    }))
}

#[cfg(test)]
mod tests;
