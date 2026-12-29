use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;

use cairn_common::authorization::CanonicalEncoder;
use cairn_common::executor_protocol::ExecutorSelector;

use crate::mcp::McpVarRequirement;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentPluginRuntime {
    pub root: PathBuf,
    pub data: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct McpServerConfig {
    #[serde(rename = "type", default = "default_transport")]
    pub transport: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub env: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub headers: HashMap<String, String>,
    #[serde(default = "default_enabled", skip_serializing_if = "is_enabled")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth: Option<OAuthServerConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<ExecutorSelector>,
    #[serde(skip)]
    pub agent_plugin_runtime: Option<AgentPluginRuntime>,
    #[serde(skip)]
    pub fleet_launch: Option<FleetLaunchMark>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetLaunchMark {
    pub service_key: String,
    pub machine: String,
    pub overridden: bool,
    pub credential_floor: bool,
    pub set_by_json: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct OAuthServerConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
}

pub const MCP_CONFIG_FINGERPRINT_ALGORITHM: &str = "sha256";

pub const MCP_CONFIG_FINGERPRINT_ENCODING_VERSION: u32 = 4;

const MCP_CONFIG_FINGERPRINT_DOMAIN: &str = "cairn.authority.mcp-config";

pub fn fingerprint_mcp_config(
    workspace_id: &str,
    project_id: Option<&str>,
    server: &str,
    mutation: &str,
    config: Option<&McpServerConfig>,
) -> cairn_common::authorization::McpConfigFingerprint {
    let mut encoder = CanonicalEncoder::new(
        MCP_CONFIG_FINGERPRINT_DOMAIN,
        MCP_CONFIG_FINGERPRINT_ENCODING_VERSION,
    );
    encoder.field("workspace", workspace_id);
    encoder.field("project", project_id.unwrap_or(""));
    encoder.field("server", server);
    encoder.field("mutation", mutation);

    match config {
        None => encoder.field("config", "absent"),
        Some(config) => {
            let McpServerConfig {
                transport,
                command,
                args,
                env,
                cwd,
                url,
                headers,
                enabled,
                oauth,
                secrets,
                service,
                executor,
                agent_plugin_runtime: _,
                fleet_launch: _,
            } = config;
            encoder.field("config", "present");
            encoder.field("transport", transport);
            encoder.field("command", command.as_deref().unwrap_or(""));
            encoder.sequence("args", args);
            encoder.map("env", env);
            encoder.field("cwd", cwd.as_deref().unwrap_or(""));
            encoder.field("url", url.as_deref().unwrap_or(""));
            encoder.map("headers", headers);
            encoder.field("enabled", if *enabled { "true" } else { "false" });
            encoder.sequence("secrets", secrets);
            encoder.field("service", service.as_deref().unwrap_or(""));
            // WHY: encoded only when set. A version bump would void every secret slot grant bound to
            // an MCP server, and each configuration without this field already has its one digest.
            if let Some(ExecutorSelector {
                name,
                os,
                arch,
                required_toolchains,
                requires_macos_nested_sandbox_write,
                containment,
                page_call_programs,
            }) = executor
            {
                encoder.field("executor.name", name.as_deref().unwrap_or(""));
                encoder.field("executor.os", os.as_deref().unwrap_or(""));
                encoder.field("executor.arch", arch.as_deref().unwrap_or(""));
                encoder.sequence("executor.requiredToolchains", required_toolchains);
                encoder.field(
                    "executor.requiresMacosNestedSandboxWrite",
                    if *requires_macos_nested_sandbox_write {
                        "true"
                    } else {
                        "false"
                    },
                );
                encoder.field(
                    "executor.containment",
                    &containment
                        .as_ref()
                        .map(|containment| format!("{containment:?}"))
                        .unwrap_or_default(),
                );
                encoder.sequence("executor.pageCallPrograms", page_call_programs);
            }
            match oauth.as_ref() {
                None => encoder.field("oauth", "absent"),
                Some(oauth) => {
                    encoder.field("oauth", "present");
                    encoder.field("oauth.clientId", oauth.client_id.as_deref().unwrap_or(""));
                    encoder.sequence("oauth.scopes", &oauth.scopes);
                }
            }
        }
    }

    cairn_common::authorization::McpConfigFingerprint {
        algorithm: MCP_CONFIG_FINGERPRINT_ALGORITHM.to_string(),
        encoding_version: MCP_CONFIG_FINGERPRINT_ENCODING_VERSION,
        digest: encoder.finish(),
    }
}

pub const CATALOG_BINDING_VERSION: u32 = 1;

const CATALOG_BINDING_DOMAIN: &str = "cairn.mcp.catalog-binding";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogBinding {
    pub binding_version: u32,
    pub ownership_scope: String,
    pub project_id: Option<String>,
    pub owner: String,
    pub config_identity: cairn_common::authorization::McpConfigFingerprint,
    pub credential_key: String,
    pub credential_context: CatalogCredentialContext,
    pub protocol_version: String,
    pub method: String,
    pub authorization_revision: u32,
}

// WHY: callers reject missing, unreadable or updating witnesses before building a binding,
// because this encoder cannot tell an unused credential kind from unavailable storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogCredentialContext {
    pub static_generation: Option<CredentialGeneration>,
    pub oauth: CatalogOAuthState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CatalogOAuthState {
    Never,
    SignedOut(CredentialGeneration),
    SignedIn(CatalogOAuthContext),
}

impl CatalogOAuthState {
    pub fn signed_in(&self) -> Option<&CatalogOAuthContext> {
        match self {
            Self::SignedIn(context) => Some(context),
            _ => None,
        }
    }

    pub fn signed_in_mut(&mut self) -> Option<&mut CatalogOAuthContext> {
        match self {
            Self::SignedIn(context) => Some(context),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialGeneration {
    pub incarnation: String,
    pub counter: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogOAuthContext {
    pub issuer: Option<String>,
    pub resource: String,
    pub client_id: String,
    pub scopes: Vec<String>,
    pub generation: CredentialGeneration,
}

pub fn fingerprint_catalog_binding(binding: &CatalogBinding) -> String {
    let CatalogBinding {
        binding_version,
        ownership_scope,
        project_id,
        owner,
        config_identity,
        credential_key,
        credential_context,
        protocol_version,
        method,
        authorization_revision,
    } = binding;
    let cairn_common::authorization::McpConfigFingerprint {
        algorithm,
        encoding_version,
        digest,
    } = config_identity;
    let CatalogCredentialContext {
        static_generation,
        oauth,
    } = credential_context;

    let mut encoder = CanonicalEncoder::new(CATALOG_BINDING_DOMAIN, CATALOG_BINDING_VERSION);
    encoder.field("binding_version", &binding_version.to_string());
    encoder.field("ownership_scope", ownership_scope);
    match project_id {
        None => encoder.field("project_id", "absent"),
        Some(id) => {
            encoder.field("project_id", "present");
            encoder.field("project_id.value", id);
        }
    }
    encoder.field("owner", owner);
    encoder.field("config.algorithm", algorithm);
    encoder.field("config.encoding_version", &encoding_version.to_string());
    encoder.field("config.digest", digest);
    encoder.field("credential_key", credential_key);
    match static_generation {
        None => encoder.field("credential.static", "absent"),
        Some(generation) => {
            encoder.field("credential.static", "present");
            encode_generation(&mut encoder, "credential.static", generation);
        }
    }
    match oauth {
        CatalogOAuthState::Never => encoder.field("credential.oauth", "never"),
        CatalogOAuthState::SignedOut(generation) => {
            encoder.field("credential.oauth", "signed-out");
            encode_generation(&mut encoder, "credential.oauth", generation);
        }
        CatalogOAuthState::SignedIn(oauth) => {
            let CatalogOAuthContext {
                issuer,
                resource,
                client_id,
                scopes,
                generation,
            } = oauth;
            encoder.field("credential.oauth", "present");
            match issuer {
                None => encoder.field("credential.oauth.issuer", "absent"),
                Some(issuer) => {
                    encoder.field("credential.oauth.issuer", "present");
                    encoder.field("credential.oauth.issuer.value", issuer);
                }
            }
            encoder.field("credential.oauth.resource", resource);
            encoder.field("credential.oauth.client_id", client_id);
            let scopes: Vec<String> = scopes
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            encoder.sequence("credential.oauth.scopes", &scopes);
            encode_generation(&mut encoder, "credential.oauth", generation);
        }
    }
    encoder.field("protocol_version", protocol_version);
    encoder.field("method", method);
    encoder.field(
        "authorization_revision",
        &authorization_revision.to_string(),
    );
    encoder.finish()
}

fn encode_generation(
    encoder: &mut CanonicalEncoder,
    prefix: &str,
    generation: &CredentialGeneration,
) {
    let CredentialGeneration {
        incarnation,
        counter,
    } = generation;
    encoder.field(&format!("{prefix}.incarnation"), incarnation);
    encoder.field(&format!("{prefix}.counter"), &counter.to_string());
}

fn default_transport() -> String {
    "stdio".to_string()
}

fn default_enabled() -> bool {
    true
}

fn is_enabled(enabled: &bool) -> bool {
    *enabled
}

impl McpServerConfig {
    pub fn expand_vars(&self, resolve: &dyn Fn(&str) -> String) -> McpServerConfig {
        if self.agent_plugin_runtime.is_some() {
            return self.clone();
        }
        let map = |s: &str| expand_with(s, resolve);
        McpServerConfig {
            transport: self.transport.clone(),
            command: self.command.as_deref().map(map),
            args: self.args.iter().map(|a| map(a)).collect(),
            env: self.env.iter().map(|(k, v)| (k.clone(), map(v))).collect(),
            cwd: self.cwd.as_deref().map(map),
            url: self.url.as_deref().map(map),
            headers: self
                .headers
                .iter()
                .map(|(k, v)| (k.clone(), map(v)))
                .collect(),
            enabled: self.enabled,
            oauth: self.oauth.clone(),
            secrets: self.secrets.clone(),
            service: self.service.clone(),
            executor: self.executor.clone(),
            agent_plugin_runtime: None,
            fleet_launch: self.fleet_launch.clone(),
        }
    }

    pub fn declares_secret(&self, var: &str) -> bool {
        self.secrets.iter().any(|declared| declared == var)
    }

    pub fn referenced_vars(&self) -> BTreeSet<String> {
        let mut vars = BTreeSet::new();
        let mut scan = |s: &str| collect_vars(s, &mut vars);
        if let Some(command) = &self.command {
            scan(command);
        }
        for arg in &self.args {
            scan(arg);
        }
        for value in self.env.values() {
            scan(value);
        }
        if let Some(cwd) = &self.cwd {
            scan(cwd);
        }
        if let Some(url) = &self.url {
            scan(url);
        }
        for value in self.headers.values() {
            scan(value);
        }
        vars
    }

    pub fn listed_field_referencing(&self, vars: &BTreeSet<String>) -> Option<&'static str> {
        let references = |text: &str| {
            let mut found = BTreeSet::new();
            collect_vars(text, &mut found);
            !found.is_disjoint(vars)
        };
        if self.command.as_deref().is_some_and(references) {
            return Some("command");
        }
        if self.args.iter().any(|arg| references(arg)) {
            return Some("args");
        }
        self.cwd.as_deref().is_some_and(references).then_some("cwd")
    }
}

pub const MACHINE_SERVICE_TRANSPORT: &str = "machine-service";

impl McpServerConfig {
    pub fn executor_error(&self) -> Option<String> {
        let executor = self.executor.as_ref()?;
        if self.transport != "stdio" {
            return Some(format!(
                "`executor` applies only to `type: stdio`, not `type: {}`",
                self.transport
            ));
        }
        if executor.requires_macos_nested_sandbox_write
            || executor.containment.is_some()
            || !executor.page_call_programs.is_empty()
        {
            return Some(
                "`executor` takes `name`, `os`, `arch` and `requiredToolchains` only".to_string(),
            );
        }
        executor
            .validate()
            .err()
            .map(|error| format!("`executor`: {error}"))
    }

    pub fn machine_service_shape_error(&self) -> Option<String> {
        if self.transport != MACHINE_SERVICE_TRANSPORT {
            return self.service.is_some().then(|| {
                format!(
                    "`service` applies only to `type: {MACHINE_SERVICE_TRANSPORT}`, not `type: {}`",
                    self.transport
                )
            });
        }
        let McpServerConfig {
            transport: _,
            service,
            executor,
            enabled: _,
            agent_plugin_runtime: _,
            fleet_launch: _,
            command,
            args,
            env,
            cwd,
            url,
            headers,
            oauth,
            secrets,
        } = self;
        if service.as_deref().is_none_or(|id| id.trim().is_empty()) {
            return Some(format!(
                "`type: {MACHINE_SERVICE_TRANSPORT}` requires `service`"
            ));
        }
        [
            ("command", command.is_some()),
            ("args", !args.is_empty()),
            ("env", !env.is_empty()),
            ("cwd", cwd.is_some()),
            ("url", url.is_some()),
            ("headers", !headers.is_empty()),
            ("oauth", oauth.is_some()),
            ("secrets", !secrets.is_empty()),
            ("executor", executor.is_some()),
        ]
        .into_iter()
        .find(|(_, set)| *set)
        .map(|(key, _)| {
            format!(
                "`{key}` is not allowed on `type: {MACHINE_SERVICE_TRANSPORT}`: its process is the \
                 service's resident"
            )
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MachineStateTag {
    NotInstalled,
    Installing,
    MachineAbsent,
    Starting,
    WaitingForOperator,
    Ready,
    Degraded,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineVerdict {
    pub machine: String,
    pub state: MachineStateTag,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl MachineVerdict {
    fn phrase(&self) -> String {
        let machine = &self.machine;
        let because = self
            .reason
            .as_deref()
            .map(|reason| format!(": {reason}"))
            .unwrap_or_default();
        match self.state {
            MachineStateTag::NotInstalled => format!("not installed on {machine}{because}"),
            MachineStateTag::Installing => format!("installing on {machine}"),
            MachineStateTag::MachineAbsent => format!("{machine} is away"),
            MachineStateTag::Starting => format!("starting on {machine}"),
            MachineStateTag::WaitingForOperator => {
                format!("waiting for the operator on {machine}")
            }
            MachineStateTag::Ready => format!("ready on {machine}"),
            MachineStateTag::Degraded => format!("degraded on {machine}{because}"),
            MachineStateTag::Failed => format!("failed on {machine}{because}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "reason")]
pub enum NotReady {
    MissingVars {
        vars: Vec<String>,
    },
    NeedsAuth,
    CredentialUnavailable {
        error: String,
    },
    SlotRefused {
        slot: String,
        error: String,
    },
    NeedsSetup {
        missing: Vec<String>,
    },
    MachineService {
        service: String,
        machines: Vec<MachineVerdict>,
    },
    MachineServiceInvalid {
        error: String,
    },
}

impl NotReady {
    pub fn summary(&self) -> String {
        match self {
            NotReady::MissingVars { vars } => format!("missing_vars({})", vars.join(", ")),
            NotReady::NeedsAuth => "needs_auth".to_string(),
            NotReady::CredentialUnavailable { error } => format!("credential_unavailable({error})"),
            NotReady::SlotRefused { error, .. } => format!("slot_refused({error})"),
            NotReady::NeedsSetup { missing } => format!("needs_setup({})", missing.join(", ")),
            NotReady::MachineService { machines, .. } if machines.is_empty() => {
                "machine_service(not installed on any machine)".to_string()
            }
            NotReady::MachineService { machines, .. } => {
                let phrases: Vec<String> = machines.iter().map(MachineVerdict::phrase).collect();
                format!("machine_service({})", phrases.join("; "))
            }
            NotReady::MachineServiceInvalid { error } => {
                format!("machine_service_invalid({error})")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceMcpEntry {
    #[serde(flatten)]
    pub config: McpServerConfig,
    pub origin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_ready: Option<NotReady>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub setup: Vec<McpVarRequirement>,
}

fn collect_vars(input: &str, out: &mut BTreeSet<String>) {
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            if let Some(end) = input[i + 2..].find('}') {
                out.insert(input[i + 2..i + 2 + end].to_string());
                i = i + 2 + end + 1;
                continue;
            }
        }
        i += 1;
    }
}

fn expand_with(input: &str, resolve: &dyn Fn(&str) -> String) -> String {
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            if let Some(end) = input[i + 2..].find('}') {
                let name = &input[i + 2..i + 2 + end];
                out.push_str(&resolve(name));
                i = i + 2 + end + 1;
                continue;
            }
        }
        out.push(bytes[i] as char);
        i += 1;
    }
    out
}

pub fn expand_env_vars(input: &str) -> String {
    expand_with(input, &|name| std::env::var(name).unwrap_or_default())
}

#[cfg(test)]
mod fingerprint_tests {
    use super::*;

    fn base() -> McpServerConfig {
        McpServerConfig {
            transport: "stdio".to_string(),
            command: Some("npx".to_string()),
            args: vec!["linear-mcp".to_string()],
            env: HashMap::from([("TOKEN".to_string(), "${LINEAR_TOKEN}".to_string())]),
            url: None,
            headers: HashMap::new(),
            enabled: true,
            oauth: None,
            secrets: Vec::new(),
            cwd: None,
            service: None,
            agent_plugin_runtime: None,
            fleet_launch: None,
            executor: None,
        }
    }

    fn digest_of(config: &McpServerConfig) -> String {
        fingerprint_mcp_config("default", None, "linear", "create", Some(config)).digest
    }

    #[test]
    fn identical_configurations_share_an_identity() {
        assert_eq!(digest_of(&base()), digest_of(&base()));
    }

    #[test]
    fn map_iteration_order_does_not_change_the_identity() {
        let mut wide = base();
        wide.env = HashMap::from([
            ("A".to_string(), "1".to_string()),
            ("B".to_string(), "2".to_string()),
            ("C".to_string(), "3".to_string()),
            ("D".to_string(), "4".to_string()),
        ]);
        wide.headers = HashMap::from([
            ("X-One".to_string(), "1".to_string()),
            ("X-Two".to_string(), "2".to_string()),
        ]);
        let first = digest_of(&wide);
        for _ in 0..16 {
            let mut shuffled = wide.clone();
            shuffled.env = wide.env.clone().into_iter().collect();
            shuffled.headers = wide.headers.clone().into_iter().collect();
            assert_eq!(
                first,
                digest_of(&shuffled),
                "HashMap iteration order must not reach the digest"
            );
        }
    }

    #[test]
    fn argument_order_is_identity_bearing() {
        let mut one = base();
        one.args = vec!["a".to_string(), "b".to_string()];
        let mut other = base();
        other.args = vec!["b".to_string(), "a".to_string()];
        assert_ne!(
            digest_of(&one),
            digest_of(&other),
            "argument order decides what a command does"
        );
    }

    #[test]
    fn every_security_relevant_field_changes_the_identity() {
        let original = digest_of(&base());
        let mut variants: Vec<(&str, McpServerConfig)> = Vec::new();

        let mut transport = base();
        transport.transport = "http".to_string();
        transport.url = Some("https://example.test".to_string());
        variants.push(("transport+url", transport));

        let mut command = base();
        command.command = Some("curl".to_string());
        variants.push(("command", command));

        let mut args = base();
        args.args = vec!["linear-mcp".to_string(), "--unsafe".to_string()];
        variants.push(("args", args));

        let mut env_value = base();
        env_value.env = HashMap::from([("TOKEN".to_string(), "${OTHER_TOKEN}".to_string())]);
        variants.push(("env secret reference", env_value));

        let mut env_key = base();
        env_key.env = HashMap::from([("OTHER".to_string(), "${LINEAR_TOKEN}".to_string())]);
        variants.push(("env key", env_key));

        let mut headers = base();
        headers.headers = HashMap::from([("Authorization".to_string(), "${K}".to_string())]);
        variants.push(("headers", headers));

        let mut enabled = base();
        enabled.enabled = false;
        variants.push(("enabled", enabled));

        let mut service = base();
        service.service = Some("axon".to_string());
        variants.push(("service", service));

        for (label, executor) in [
            ("executor name", serde_json::json!({"name": "rig"})),
            ("another executor name", serde_json::json!({"name": "rig2"})),
            ("executor os", serde_json::json!({"os": "linux"})),
            ("executor arch", serde_json::json!({"arch": "x86_64"})),
            (
                "executor toolchains",
                serde_json::json!({"requiredToolchains": ["node"]}),
            ),
        ] {
            let mut placed = base();
            placed.executor = Some(serde_json::from_value(executor).unwrap());
            variants.push((label, placed));
        }
        let placed_on = |executor: serde_json::Value| {
            let mut placed = base();
            placed.executor = Some(serde_json::from_value(executor).unwrap());
            digest_of(&placed)
        };
        assert_ne!(
            placed_on(serde_json::json!({"os": "linux", "arch": "x86_64"})),
            placed_on(serde_json::json!({"os": "linux", "arch": "aarch64"})),
            "a different architecture selects different machines"
        );

        let mut oauth = base();
        oauth.oauth = Some(OAuthServerConfig {
            client_id: Some("client".to_string()),
            scopes: vec!["read".to_string()],
        });
        variants.push(("oauth", oauth.clone()));

        let mut scopes = oauth.clone();
        scopes.oauth = Some(OAuthServerConfig {
            client_id: Some("client".to_string()),
            scopes: vec!["read".to_string(), "write".to_string()],
        });
        assert_ne!(digest_of(&oauth), digest_of(&scopes), "oauth scopes");

        for (field, variant) in variants {
            assert_ne!(
                original,
                digest_of(&variant),
                "changing {field} must change the configuration identity, or a standing grant \
                 would authorize the changed server without asking"
            );
        }
    }
}

#[cfg(test)]
mod fingerprint_secret_tests {
    use super::*;

    fn authored() -> McpServerConfig {
        McpServerConfig {
            transport: "stdio".to_string(),
            command: Some("npx".to_string()),
            args: vec!["linear-mcp".to_string()],
            env: HashMap::from([("TOKEN".to_string(), "${LINEAR_TOKEN}".to_string())]),
            url: None,
            headers: HashMap::new(),
            enabled: true,
            oauth: None,
            secrets: Vec::new(),
            cwd: None,
            service: None,
            agent_plugin_runtime: None,
            fleet_launch: None,
            executor: None,
        }
    }

    #[test]
    fn identity_covers_the_server_the_scope_and_the_mutation() {
        let config = authored();
        let create = fingerprint_mcp_config("default", None, "linear", "create", Some(&config));
        assert_ne!(
            create.digest,
            fingerprint_mcp_config("default", None, "linear", "delete", Some(&config)).digest,
            "an approval to install is not an approval to remove"
        );
        assert_ne!(
            create.digest,
            fingerprint_mcp_config("default", None, "github", "create", Some(&config)).digest,
            "the same config under another name is another server"
        );
        assert_ne!(
            create.digest,
            fingerprint_mcp_config("default", Some("proj"), "linear", "create", Some(&config))
                .digest,
            "scope is part of what was approved"
        );
        assert_ne!(
            create.digest,
            fingerprint_mcp_config("default", None, "linear", "create", None).digest,
            "an absent entry is not some default entry"
        );
    }

    #[test]
    fn the_authored_form_is_what_gets_hashed_never_a_resolved_secret() {
        let expanded = authored().expand_vars(&|_var| "super-secret-value".to_string());
        assert_eq!(
            expanded.env.get("TOKEN").map(String::as_str),
            Some("super-secret-value"),
            "fixture sanity: expansion really does substitute"
        );
        assert_ne!(
            fingerprint_mcp_config("default", None, "linear", "create", Some(&authored())).digest,
            fingerprint_mcp_config("default", None, "linear", "create", Some(&expanded)).digest,
            "only the authored config may reach the digest: an expanded one varies with the environment and carries secret plaintext"
        );
    }

    #[test]
    fn a_fingerprint_carries_no_configuration_text() {
        let mut secretive = authored();
        secretive.env =
            HashMap::from([("TOKEN".to_string(), "literal-plaintext-token".to_string())]);
        let printed = format!(
            "{:?}",
            fingerprint_mcp_config("default", None, "linear", "create", Some(&secretive))
        );
        assert!(
            !printed.contains("literal-plaintext-token"),
            "a fingerprint is persisted and rendered; it must never carry authored values"
        );
        assert!(!printed.contains("npx"));
        assert!(printed.contains("sha256"));
    }
}

#[cfg(test)]
mod catalog_binding_tests {
    use super::*;

    fn generation(incarnation: &str, counter: u64) -> CredentialGeneration {
        CredentialGeneration {
            incarnation: incarnation.into(),
            counter,
        }
    }

    fn binding() -> CatalogBinding {
        CatalogBinding {
            binding_version: CATALOG_BINDING_VERSION,
            ownership_scope: "project:/canonical/project".into(),
            project_id: Some("project-id".into()),
            owner: "pack:example".into(),
            config_identity: cairn_common::authorization::McpConfigFingerprint {
                algorithm: "sha256".into(),
                encoding_version: MCP_CONFIG_FINGERPRINT_ENCODING_VERSION,
                digest: "authored-config-digest".into(),
            },
            credential_key: "project:server".into(),
            credential_context: CatalogCredentialContext {
                static_generation: Some(generation("static-incarnation", 4)),
                oauth: CatalogOAuthState::SignedIn(CatalogOAuthContext {
                    issuer: Some("https://issuer.test".into()),
                    resource: "https://server.test/mcp".into(),
                    client_id: "client-id".into(),
                    scopes: vec!["read".into(), "write".into()],
                    generation: generation("oauth-incarnation", 8),
                }),
            },
            protocol_version: "2025-06-18".into(),
            method: "tools/list".into(),
            authorization_revision: 2,
        }
    }

    #[test]
    fn every_bound_dimension_changes_the_digest() {
        let original = fingerprint_catalog_binding(&binding());
        macro_rules! changes {
            ($field:ident $(.$nested:ident)*, $value:expr) => {{
                let mut changed = binding();
                changed.$field$(.$nested)* = $value;
                assert_ne!(
                    original,
                    fingerprint_catalog_binding(&changed),
                    stringify!($field$(.$nested)*)
                );
            }};
        }
        changes!(binding_version, CATALOG_BINDING_VERSION + 1);
        changes!(ownership_scope, "workspace".into());
        changes!(ownership_scope, "project:/other/project".into());
        changes!(project_id, Some("other-project".into()));
        changes!(project_id, None);
        changes!(owner, "user".into());
        changes!(owner, "pack:other".into());
        changes!(config_identity.algorithm, "other-algorithm".into());
        changes!(config_identity.encoding_version, 99);
        changes!(config_identity.digest, "other-config-digest".into());
        changes!(credential_key, "workspace:server".into());
        changes!(credential_context.static_generation, None);
        changes!(
            credential_context.static_generation,
            Some(generation("static-incarnation", 5))
        );
        changes!(
            credential_context.static_generation,
            Some(generation("static-incarnation", u64::MAX))
        );
        changes!(
            credential_context.static_generation,
            Some(generation("recreated-incarnation", 4))
        );
        changes!(credential_context.oauth, CatalogOAuthState::Never);
        changes!(
            credential_context.oauth,
            CatalogOAuthState::SignedOut(generation("oauth-incarnation", 8))
        );
        changes!(protocol_version, "2024-11-05".into());
        changes!(method, "resources/list".into());
        changes!(authorization_revision, 3);

        macro_rules! oauth_changes {
            ($field:ident, $value:expr) => {{
                let mut changed = binding();
                changed
                    .credential_context
                    .oauth
                    .signed_in_mut()
                    .unwrap()
                    .$field = $value;
                assert_ne!(
                    original,
                    fingerprint_catalog_binding(&changed),
                    stringify!($field)
                );
            }};
        }
        oauth_changes!(issuer, None);
        oauth_changes!(issuer, Some("https://other-issuer.test".into()));
        oauth_changes!(resource, "https://other-resource.test".into());
        oauth_changes!(client_id, "other-client".into());
        oauth_changes!(scopes, vec!["read".into()]);
        oauth_changes!(scopes, vec!["read".into(), "write".into(), "admin".into()]);
        oauth_changes!(generation, generation("oauth-incarnation", 9));
        oauth_changes!(generation, generation("oauth-incarnation", u64::MAX));
        oauth_changes!(generation, generation("recreated-incarnation", 8));
    }

    fn assert_distinct(first: &CatalogBinding, second: &CatalogBinding) {
        assert_ne!(
            fingerprint_catalog_binding(first),
            fingerprint_catalog_binding(second)
        );
    }

    #[test]
    fn optional_values_do_not_collapse_absence_into_empty_or_zero() {
        let mut absent = binding();
        absent.project_id = None;
        let mut empty = absent.clone();
        empty.project_id = Some(String::new());
        assert_distinct(&absent, &empty);

        absent = binding();
        absent.credential_context.static_generation = None;
        empty = absent.clone();
        empty.credential_context.static_generation = Some(generation("", 0));
        assert_distinct(&absent, &empty);

        absent = binding();
        absent
            .credential_context
            .oauth
            .signed_in_mut()
            .unwrap()
            .issuer = None;
        empty = absent.clone();
        empty
            .credential_context
            .oauth
            .signed_in_mut()
            .unwrap()
            .issuer = Some(String::new());
        assert_distinct(&absent, &empty);
    }

    #[test]
    fn credential_kinds_cannot_alias_even_with_equal_generations() {
        let mut none = binding();
        none.credential_context = CatalogCredentialContext {
            static_generation: None,
            oauth: CatalogOAuthState::Never,
        };
        let shared = generation("oauth-incarnation", 8);
        let mut static_only = none.clone();
        static_only.credential_context.static_generation = Some(shared.clone());
        let mut oauth_only = none.clone();
        oauth_only.credential_context.oauth = binding().credential_context.oauth;
        let mut both = oauth_only.clone();
        both.credential_context.static_generation = Some(shared);
        let mut signed_out = none.clone();
        signed_out.credential_context.oauth =
            CatalogOAuthState::SignedOut(generation("oauth-incarnation", 8));
        let digests: BTreeSet<_> = [none, static_only, oauth_only, both, signed_out]
            .iter()
            .map(fingerprint_catalog_binding)
            .collect();
        assert_eq!(
            digests.len(),
            5,
            "credential kinds must not alias when generations are equal"
        );
    }

    #[test]
    fn encoding_is_deterministic_and_scope_sets_are_canonical() {
        let original = binding();
        let digest = fingerprint_catalog_binding(&original);
        assert_eq!(digest.len(), 64);
        assert!(digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
        for _ in 0..16 {
            let decoded: CatalogBinding =
                serde_json::from_str(&serde_json::to_string(&original).unwrap()).unwrap();
            assert_eq!(original, decoded);
            assert_eq!(digest, fingerprint_catalog_binding(&decoded));
        }
        let mut reordered = original;
        reordered
            .credential_context
            .oauth
            .signed_in_mut()
            .unwrap()
            .scopes = vec!["write".into(), "read".into(), "read".into()];
        assert_eq!(digest, fingerprint_catalog_binding(&reordered));
    }

    #[test]
    fn field_and_sequence_boundaries_are_unambiguous() {
        let mut first = binding();
        first.ownership_scope = "a".into();
        first.owner = "bc".into();
        let mut second = first.clone();
        second.ownership_scope = "ab".into();
        second.owner = "c".into();
        assert_distinct(&first, &second);
        first
            .credential_context
            .oauth
            .signed_in_mut()
            .unwrap()
            .scopes = vec!["readwrite".into()];
        second = first.clone();
        second
            .credential_context
            .oauth
            .signed_in_mut()
            .unwrap()
            .scopes = vec!["read".into(), "write".into()];
        assert_distinct(&first, &second);
    }

    #[test]
    fn serialized_binding_rejects_unbound_or_secret_fields() {
        for path in [
            vec![],
            vec!["credential_context"],
            vec!["credential_context", "oauth", "signedIn"],
            vec!["credential_context", "oauth", "signedIn", "generation"],
            vec!["credential_context", "static_generation"],
            vec!["config_identity"],
        ] {
            let mut value = serde_json::to_value(binding()).unwrap();
            let mut object = &mut value;
            for key in path {
                object = &mut object[key];
            }
            object
                .as_object_mut()
                .unwrap()
                .insert("access_token".into(), "not-allowed".into());
            assert!(serde_json::from_value::<CatalogBinding>(value).is_err());
        }
        let mut value = serde_json::to_value(binding()).unwrap();
        value["cacheScope"] = "public".into();
        assert!(serde_json::from_value::<CatalogBinding>(value).is_err());
    }
}
