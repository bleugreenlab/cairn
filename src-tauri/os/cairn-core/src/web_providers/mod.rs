pub mod choices;
mod migrate;
pub mod oauth;

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use cairn_packs::provider::binding::McpBinding;
use cairn_packs::provider::http::{Inputs, PreparedRequest};
use cairn_packs::provider::{self, Adapter, CredentialDecl, CredentialKind, PackProvider, Slot};
use cairn_packs::server_config::NotReady;

use crate::security::BrokeredSecret;

pub use migrate::{migrate_credentials, migrate_workspace, MigrationReport};

pub const LIBRARY_LOCATION: &str = "the Library";

const MCP_SLOT_TIMEOUT_MS: u32 = 120_000;

type Options = HashMap<String, serde_yaml::Value>;

pub fn scalar_key(slot: Slot) -> &'static str {
    match slot {
        Slot::WebSearch => "activeWebSearch",
        Slot::WebFetch => "activeWebFetch",
        Slot::Pdf => "activePdf",
    }
}

pub fn options_key(slot: Slot) -> &'static str {
    match slot {
        Slot::WebSearch => "webSearch",
        Slot::WebFetch => "webFetch",
        Slot::Pdf => "pdf",
    }
}

pub fn builtin_default(slot: Slot) -> Option<&'static str> {
    match slot {
        Slot::WebSearch => None,
        Slot::WebFetch => Some("regular"),
        Slot::Pdf => Some("local"),
    }
}

fn builtin_label(slot: Slot) -> Option<&'static str> {
    match slot {
        Slot::WebSearch => None,
        Slot::WebFetch => Some("Regular"),
        Slot::Pdf => Some("Local"),
    }
}

pub fn active_name(config_dir: &Path, slot: Slot) -> Option<String> {
    let file = crate::config::settings::load_settings_file(config_dir).ok()?;
    let name = match slot {
        Slot::WebSearch => file.active_web_search,
        Slot::WebFetch => file.active_web_fetch,
        Slot::Pdf => file.active_pdf,
    }?;
    let name = name.trim().to_string();
    (!name.is_empty()).then_some(name)
}

pub fn load_options(config_dir: &Path, slot: Slot, pack: &str) -> Options {
    let Ok(file) = crate::config::settings::load_settings_file(config_dir) else {
        return Options::new();
    };
    match slot {
        Slot::WebSearch => file.web_search,
        Slot::WebFetch => file.web_fetch,
        Slot::Pdf => file.pdf,
    }
    .and_then(|mut map| map.remove(pack))
    .unwrap_or_default()
}

pub fn installed_provider(
    config_dir: &Path,
    pack: &str,
    slot: Slot,
) -> Result<Option<PackProvider>, String> {
    if cairn_packs::lock::read_lock(config_dir, pack).is_none() {
        return Ok(None);
    }
    provider::load_pack_provider(&cairn_packs::lock::pack_dir(config_dir, pack), pack, slot)
}

pub fn installed_providers(
    config_dir: &Path,
    slot: Slot,
) -> Vec<Result<PackProvider, (String, String)>> {
    cairn_packs::installed_packs(config_dir)
        .into_iter()
        .filter(|lock| {
            lock.items.iter().any(|item| {
                item.kind == cairn_packs::PackItemKind::Provider && item.id == slot.as_str()
            })
        })
        .filter_map(
            |lock| match installed_provider(config_dir, &lock.id, slot) {
                Ok(Some(provider)) => Some(Ok(provider)),
                Ok(None) => None,
                Err(error) => Some(Err((lock.id, error))),
            },
        )
        .collect()
}

#[derive(Debug)]
pub enum Resolved {
    Unconfigured,
    NotInstalled { name: String },
    Invalid { name: String, error: String },
    Provider(Box<Active>),
}

#[derive(Debug)]
pub struct Active {
    pub provider: PackProvider,
    pub options: Options,
}

pub fn resolve(config_dir: &Path, slot: Slot) -> Resolved {
    let Some(name) = active_name(config_dir, slot) else {
        return Resolved::Unconfigured;
    };
    if builtin_default(slot) == Some(name.as_str()) {
        return Resolved::Unconfigured;
    }
    match installed_provider(config_dir, &name, slot) {
        Ok(Some(provider)) => Resolved::Provider(Box::new(Active {
            options: load_options(config_dir, slot, &name),
            provider,
        })),
        Ok(None) => Resolved::NotInstalled { name },
        Err(error) => Resolved::Invalid { name, error },
    }
}

pub fn credential_present(pack: &str, credential: &CredentialDecl) -> Result<bool, String> {
    match &credential.kind {
        CredentialKind::Secret { var } => crate::config::secrets::has_secret(
            &crate::config::secrets::pack_credential_key(pack, &credential.name),
            var,
        ),
        CredentialKind::OAuth { .. } => {
            let status = oauth::status(pack, &credential.name);
            match status.state.as_str() {
                "authorized" => Ok(true),
                "error" => Err(status
                    .detail
                    .unwrap_or_else(|| "OAuth credential store unavailable".to_string())),
                _ => Ok(false),
            }
        }
    }
}

pub fn credential_readiness(pack: &str, credential: &CredentialDecl) -> Option<NotReady> {
    match credential_present(pack, credential) {
        Ok(true) => None,
        Ok(false) => Some(match &credential.kind {
            CredentialKind::Secret { var } => NotReady::MissingVars {
                vars: vec![var.clone()],
            },
            CredentialKind::OAuth { .. } => NotReady::NeedsAuth,
        }),
        Err(error) => Some(NotReady::CredentialUnavailable { error }),
    }
}

fn binding_readiness(config_dir: &Path, binding: &McpBinding) -> Option<NotReady> {
    let entries = crate::config::mcp_servers::workspace_mcp_entries(
        config_dir,
        &crate::config::machine_services::MachineServiceSnapshot::empty(),
    );
    match entries.get(&binding.server) {
        Some(entry) => entry.not_ready.clone(),
        None => Some(NotReady::NeedsSetup {
            missing: vec![format!("MCP server `{}`", binding.server)],
        }),
    }
}

pub fn readiness(config_dir: &Path, provider: &PackProvider) -> Option<NotReady> {
    let reach = match (&provider.provider.adapter, &provider.credential) {
        (Adapter::Mcp(binding), _) => binding_readiness(config_dir, binding),
        (Adapter::Http(_), Some(credential)) => credential_readiness(&provider.pack, credential),
        (Adapter::Http(_), None) => None,
    };
    reach.or_else(|| {
        let options = load_options(config_dir, provider.provider.slot, &provider.pack);
        cairn_packs::provider_options::missing_required(&provider.provider.options, &options).map(
            |option| NotReady::NeedsSetup {
                missing: vec![option.label.clone()],
            },
        )
    })
}

fn installed_credential(
    config_dir: &Path,
    pack: &str,
    credential: &str,
) -> Result<CredentialDecl, String> {
    if cairn_packs::lock::read_lock(config_dir, pack).is_none() {
        return Err(format!("Pack `{pack}` is not installed"));
    }
    provider::load_pack_credentials(&cairn_packs::lock::pack_dir(config_dir, pack), pack)?
        .into_iter()
        .find(|declared| declared.name == credential)
        .ok_or_else(|| format!("Pack `{pack}` declares no credential `{credential}`"))
}

pub fn store_credential(
    config_dir: &Path,
    pack: &str,
    credential: &str,
    value: &str,
) -> Result<(), String> {
    let declared = installed_credential(config_dir, pack, credential)?;
    let CredentialKind::Secret { var } = &declared.kind else {
        return Err(format!(
            "`{pack}/{credential}` is an OAuth credential: connect it instead of pasting a value"
        ));
    };
    let value = value.trim();
    if value.is_empty() {
        return Err(format!(
            "An empty value cannot be stored for {var}; clear it instead"
        ));
    }
    crate::config::secrets::set_secret(
        &crate::config::secrets::pack_credential_key(pack, credential),
        var,
        value,
    )
}

pub fn delete_credential(config_dir: &Path, pack: &str, credential: &str) -> Result<(), String> {
    let declared = installed_credential(config_dir, pack, credential)?;
    match &declared.kind {
        CredentialKind::Secret { var } => crate::config::secrets::delete_secret(
            &crate::config::secrets::pack_credential_key(pack, credential),
            var,
        ),
        CredentialKind::OAuth { .. } => oauth::sign_out(pack, credential),
    }
}

pub async fn credential_value(
    pack: &str,
    credential: &CredentialDecl,
    purpose: &str,
) -> Result<Option<BrokeredSecret>, String> {
    match &credential.kind {
        CredentialKind::Secret { var } => {
            crate::security::broker::pack_credential(pack, &credential.name, var, purpose)
        }
        CredentialKind::OAuth { .. } => {
            crate::security::broker::pack_oauth_token(pack, &credential.name, purpose).await
        }
    }
}

pub fn set_active(config_dir: &Path, slot: Slot, name: Option<&str>) -> Result<(), String> {
    let name = name.map(str::trim).filter(|name| !name.is_empty());
    if let Some(name) = name {
        if builtin_default(slot) != Some(name)
            && installed_provider(config_dir, name, slot)?.is_none()
        {
            return Err(format!(
                "`{name}` is not an installed {} provider",
                slot.noun()
            ));
        }
    }
    crate::config::settings::mutate_workspace_settings(
        config_dir,
        "cairn: update settings",
        |root| {
            let key = serde_yaml::Value::String(scalar_key(slot).to_string());
            match name {
                Some(name) if builtin_default(slot) != Some(name) => {
                    root.insert(key, serde_yaml::Value::String(name.to_string()));
                }
                _ => {
                    root.remove(&key);
                }
            }
            Ok(())
        },
    )
}

pub fn upsert_options(
    config_dir: &Path,
    slot: Slot,
    pack: &str,
    options: &Options,
) -> Result<(), String> {
    let provider = installed_provider(config_dir, pack, slot)?
        .ok_or_else(|| format!("`{pack}` is not an installed {} provider", slot.noun()))?;
    cairn_packs::provider_options::validate_options(
        &provider.provider.options,
        options,
        &format!("{} {}", provider.provider.label, slot.noun()),
    )?;
    crate::config::settings::mutate_workspace_settings(
        config_dir,
        "cairn: update settings",
        |root| {
            let map = root
                .entry(serde_yaml::Value::String(options_key(slot).to_string()))
                .or_insert_with(|| serde_yaml::Value::Mapping(serde_yaml::Mapping::new()));
            let map = map
                .as_mapping_mut()
                .ok_or_else(|| format!("`{}` in config is not a mapping", options_key(slot)))?;
            map.insert(
                serde_yaml::Value::String(pack.to_string()),
                serde_yaml::to_value(options)
                    .map_err(|error| format!("Failed to serialize options: {error}"))?,
            );
            Ok(())
        },
    )
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotView {
    pub slot: Slot,
    pub active: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub builtin: Option<BuiltinView>,
    pub providers: Vec<ProviderView>,
    pub invalid: Vec<InvalidProviderView>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuiltinView {
    pub id: &'static str,
    pub label: &'static str,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderView {
    pub pack: String,
    pub label: String,
    pub active: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub not_ready: Option<NotReady>,
    pub options: Vec<cairn_packs::provider_options::ProviderOption>,
    pub saved_options: Options,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential: Option<CredentialView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_server: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialView {
    pub name: String,
    pub label: String,
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub var: Option<String>,
    pub present: bool,
    pub hosts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub setup: Option<cairn_packs::mcp::McpVarSetup>,
}

impl CredentialView {
    pub fn of(pack: &str, credential: &CredentialDecl, installed: bool) -> Self {
        CredentialView {
            name: credential.name.clone(),
            label: credential.label.clone(),
            kind: match credential.kind {
                CredentialKind::Secret { .. } => "secret",
                CredentialKind::OAuth { .. } => "oauth",
            },
            var: credential.var().map(str::to_string),
            present: installed && credential_present(pack, credential).unwrap_or(false),
            hosts: credential.hosts.clone(),
            setup: credential.setup.clone(),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvalidProviderView {
    pub pack: String,
    pub error: String,
}

impl ProviderView {
    pub fn of(config_dir: &Path, provider: &PackProvider, active: bool) -> Self {
        ProviderView {
            pack: provider.pack.clone(),
            label: provider.provider.label.clone(),
            active,
            options: provider.provider.options.clone(),
            saved_options: cairn_packs::provider_options::usable_options(
                &provider.provider.options,
                &load_options(config_dir, provider.provider.slot, &provider.pack),
            ),
            credential: provider
                .credential
                .as_ref()
                .map(|credential| CredentialView::of(&provider.pack, credential, true)),
            mcp_server: match &provider.provider.adapter {
                Adapter::Mcp(binding) => Some(binding.server.clone()),
                Adapter::Http(_) => None,
            },
            not_ready: readiness(config_dir, provider),
        }
    }
}

pub fn slot_view(config_dir: &Path, slot: Slot) -> SlotView {
    let active = active_name(config_dir, slot).filter(|name| builtin_default(slot) != Some(name));
    let mut providers = Vec::new();
    let mut invalid = Vec::new();
    for entry in installed_providers(config_dir, slot) {
        match entry {
            Ok(provider) => {
                let is_active = active.as_deref() == Some(provider.pack.as_str());
                providers.push(ProviderView::of(config_dir, &provider, is_active));
            }
            Err((pack, error)) => invalid.push(InvalidProviderView { pack, error }),
        }
    }
    SlotView {
        slot,
        active,
        builtin: builtin_default(slot)
            .zip(builtin_label(slot))
            .map(|(id, label)| BuiltinView { id, label }),
        providers,
        invalid,
    }
}

pub fn slot_views(config_dir: &Path) -> Vec<SlotView> {
    Slot::ALL
        .into_iter()
        .map(|slot| slot_view(config_dir, slot))
        .collect()
}

pub fn offered_labels(config_dir: &Path, slot: Slot) -> Vec<String> {
    let Some(resource_dir) = cairn_packs::source_dir(config_dir) else {
        return Vec::new();
    };
    let mut labels: Vec<String> = cairn_packs::discover_available_packs(&resource_dir)
        .into_iter()
        .filter(|manifest| {
            matches!(
                provider::load_pack_provider(&manifest.root, &manifest.id, slot),
                Ok(Some(_))
            )
        })
        .map(|manifest| manifest.name)
        .collect();
    labels.sort();
    labels
}

#[doc(hidden)]
pub fn may_reach(hosts: &[String], url: &url::Url) -> bool {
    url.scheme() == "https"
        && url
            .host_str()
            .is_some_and(|host| hosts.contains(&host.to_ascii_lowercase()))
}

#[derive(Debug)]
pub enum SendError {
    HostRefused(String),
    Request(String),
    Timeout,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HostRefused(message) | Self::Request(message) => f.write_str(message),
            Self::Timeout => f.write_str("request timed out"),
        }
    }
}

#[derive(Debug)]
struct RefusedRedirect(String);

impl std::error::Error for RefusedRedirect {}

impl std::fmt::Display for RefusedRedirect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a redirect to `{}` was refused: the credential may only reach its own hosts",
            self.0
        )
    }
}

// WHY: reqwest strips Authorization on cross-host redirects but can retain custom credential headers.
pub async fn send(
    pack: &str,
    credential: &CredentialDecl,
    prepared: &PreparedRequest,
    deadline: Duration,
) -> Result<reqwest::Response, SendError> {
    let hosts = credential.hosts.clone();
    let url = url::Url::parse(&prepared.url)
        .map_err(|e| SendError::Request(format!("invalid request URL: {e}")))?;
    if !may_reach(&hosts, &url) {
        return Err(SendError::HostRefused(format!(
            "refusing to send credential `{pack}/{}` to `{}`, which is not in its hosts",
            credential.name,
            url.host_str().unwrap_or_default()
        )));
    }
    let policy = reqwest::redirect::Policy::custom(move |attempt| {
        if !may_reach(&hosts, attempt.url()) {
            let next = attempt.url().host_str().unwrap_or_default().to_string();
            attempt.error(RefusedRedirect(next))
        } else if attempt.previous().len() >= 10 {
            attempt.error("too many redirects")
        } else {
            attempt.follow()
        }
    });
    let client = cairn_tls::client_builder()
        .redirect(policy)
        .build()
        .map_err(|e| SendError::Request(e.to_string()))?;
    let method =
        reqwest::Method::from_bytes(prepared.method.as_bytes()).unwrap_or(reqwest::Method::GET);
    let mut request = client.request(method, url).timeout(deadline);
    for (name, value) in &prepared.headers {
        request = request.header(name, value);
    }
    if let Some(body) = &prepared.body {
        request = request.body(body.clone());
    }
    request.send().await.map_err(|error| {
        let mut cause = std::error::Error::source(&error);
        while let Some(source) = cause {
            if let Some(refused) = source.downcast_ref::<RefusedRedirect>() {
                return SendError::HostRefused(refused.to_string());
            }
            cause = source.source();
        }
        if error.is_timeout() {
            SendError::Timeout
        } else {
            SendError::Request(error.without_url().to_string())
        }
    })
}

pub enum McpOutcome {
    Text(String),
    NotConnected,
}

pub async fn mcp_call(
    orch: &crate::orchestrator::Orchestrator,
    provider: &PackProvider,
    binding: &McpBinding,
    inputs: &Inputs<'_>,
) -> Result<McpOutcome, String> {
    use crate::config::mcp_servers::McpServerConfigExt;
    let label = &provider.provider.label;
    let noun = provider.provider.slot.noun();
    let Some(gateway) = orch.mcp_gateway() else {
        return Err(format!(
            "The {label} {noun} provider needs the MCP gateway, which is not available in this host."
        ));
    };
    let machines = crate::config::machine_services::MachineServiceSnapshot::capture(orch);
    let entries =
        crate::config::mcp_servers::resolve_mcp_server_entries(&orch.config_dir, None, &machines);
    let Some(entry) = entries.get(&binding.server) else {
        return Ok(McpOutcome::NotConnected);
    };
    let key = cairn_config::mcp_servers::credential_key(&binding.server, None);
    let brokered = entry
        .config
        .brokered(&key, &format!("{label} {noun}"))
        .await?;
    call_binding(gateway.as_ref(), &brokered, &key, provider, binding, inputs)
        .await
        .map(McpOutcome::Text)
}

async fn call_binding(
    gateway: &dyn crate::gateway::McpGateway,
    config: &crate::security::BrokeredMcpConfig,
    key: &str,
    provider: &PackProvider,
    binding: &McpBinding,
    inputs: &Inputs<'_>,
) -> Result<String, String> {
    let arguments = cairn_packs::provider::binding::arguments(&provider.provider, binding, inputs);
    gateway
        .call_tool(
            &format!("cairn-{}", provider.provider.slot.as_str()),
            key,
            config,
            &binding.tool,
            arguments,
            Some(MCP_SLOT_TIMEOUT_MS),
        )
        .await
        .map(|result| result.text)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_packs::provider::http::PreparedRequest;
    use std::path::PathBuf;

    use cairn_core_base::services::{RealFileSystem, RealGitClient};

    use std::path::Path;

    pub fn write(path: &Path, text: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    pub fn fixture_pack(resources: &Path, id: &str, var: &str) {
        let root = resources.join("packs").join(id);
        write(
            &root.join("cairn-pack.yaml"),
            &format!("cairnVersion: 1\nid: {id}\nname: Fixture {id}\nversion: 1.0.0\ndescription: d\ndefault: false\n"),
        );
        write(
            &root.join("credentials/api-key.yaml"),
            &format!("label: Key\nkind: secret\nvar: {var}\nhosts: [api.{id}.test]\naccessors: [provider:web-search]\n"),
        );
        write(
            &root.join("providers/web-search.yaml"),
            &format!(
                "label: Fixture\nprovides: web-search\ncredential: api-key\noptions:\n  - {{ key: count, label: Count, number: {{ min: 1, max: 9, integer: true }}, default: 3 }}\nadapter:\n  http:\n    request:\n      method: GET\n      url: https://api.{id}.test/?q=${{query|query}}&n=${{options.count|query}}\n      headers: {{ X-Key: \"${{credential}}\" }}\n    response:\n      results: results\n      fields: {{ url: [url] }}\n"
            ),
        );
    }

    pub fn settings(config: &Path, text: &str) {
        write(&crate::config::settings::get_settings_path(config), text);
    }

    pub fn install(resources: &Path, config: &Path, id: &str) {
        cairn_packs::sync_one_pack(&RealGitClient, &RealFileSystem, resources, config, id).unwrap();
    }

    pub async fn orchestrator(config: &Path) -> crate::orchestrator::Orchestrator {
        use std::sync::Arc;
        let local = cairn_core_base::storage::LocalDb::open_migrated_for_test(
            tempfile::tempdir().unwrap().keep().join("web-providers.db"),
        )
        .await
        .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        crate::orchestrator::OrchestratorBuilder::new(
            Arc::new(cairn_core_base::db::DbState::new(Arc::new(local), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            config.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    pub fn read_request() -> crate::callback::types::McpCallbackRequest {
        crate::callback::types::McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: String::new(),
            run_id: None,
            tool: "read".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
        }
    }

    pub fn app_resources() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    pub fn provider_of(resolved: Resolved) -> Box<Active> {
        match resolved {
            Resolved::Provider(active) => active,
            other => panic!("expected a provider, got {other:?}"),
        }
    }

    pub fn choices_pack(resources: &Path, id: &str, var: &str) {
        let root = resources.join("packs").join(id);
        write(
            &root.join("cairn-pack.yaml"),
            &format!("cairnVersion: 1\nid: {id}\nname: Fixture {id}\nversion: 1.0.0\ndescription: d\ndefault: false\n"),
        );
        write(
            &root.join("credentials/api-key.yaml"),
            &format!("label: Key\nkind: secret\nvar: {var}\nhosts: [api.{id}.test]\naccessors: [provider:web-fetch]\n"),
        );
        write(
            &root.join("providers/web-fetch.yaml"),
            &r#"label: Fixture
provides: web-fetch
credential: api-key
options:
  - key: account
    label: Account
    required: true
    select:
      from:
        request: { method: GET, url: "https://api.ID.test/accounts", headers: { X-Key: "${credential}" } }
        items: result
        value: id
        label: name
  - { key: mode, label: Mode, select: [[a, A], [b, B]], default: a }
adapter:
  http:
    request:
      method: GET
      url: https://api.ID.test/accounts/${options.account|query}/render?u=${target|query}&m=${options.mode|query}
      headers: { X-Key: "${credential}" }
    response:
      markdown: body
"#
            .replace("ID", id),
        );
    }

    pub fn accounts(items: &str) -> String {
        format!(r#"{{"success":true,"result":[{items}]}}"#)
    }

    pub fn listing(
        seen: &std::sync::Arc<std::sync::Mutex<Vec<PreparedRequest>>>,
        answer: impl Fn() -> choices::test_listing::Answer + Send + Sync + 'static,
    ) -> choices::test_listing::StandIn {
        let seen = seen.clone();
        std::sync::Arc::new(move |request| {
            seen.lock().unwrap().push(request);
            answer()
        })
    }
}
