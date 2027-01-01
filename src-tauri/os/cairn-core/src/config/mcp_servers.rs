use cairn_config::fleet::MachineServiceKey;
use cairn_config::mcp_servers::{
    delete_mcp_server, delete_mcp_server_from_file, upsert_mcp_server, upsert_mcp_server_in_file,
};
pub use cairn_packs::server_config::*;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use super::machine_services::MachineServiceSnapshot;
use crate::models::AgentReach;
use cairn_core_base::project_source_context::ProjectSourceContext;

pub trait McpServerConfigExt {
    fn brokered(
        &self,
        credential_key: &str,
        purpose: &str,
    ) -> impl std::future::Future<Output = Result<crate::security::BrokeredMcpConfig, String>> + Send;
    fn readiness(&self, credential_key: &str) -> Option<NotReady>;
}
impl McpServerConfigExt for McpServerConfig {
    fn brokered(
        &self,
        credential_key: &str,
        purpose: &str,
    ) -> impl std::future::Future<Output = Result<crate::security::BrokeredMcpConfig, String>> + Send
    {
        let authored = self.clone();
        let credential_key = credential_key.to_string();
        let purpose = purpose.to_string();
        async move {
            crate::security::broker::mcp_server(
                &credential_key,
                &authored,
                &HashMap::new(),
                &purpose,
            )
            .await
        }
    }
    fn readiness(&self, credential_key: &str) -> Option<NotReady> {
        let mut missing = match crate::security::broker::slot::mcp_readiness(credential_key, self) {
            Ok(missing) => missing,
            Err(not_ready) => return Some(not_ready),
        };
        for var in self.referenced_vars() {
            if crate::security::broker::slot::parse_reference(&var).is_some() {
                continue;
            }
            match crate::security::broker::mcp_var_is_set(credential_key, self, &var) {
                Ok(true) => {}
                Ok(false) => missing.push(var),
                Err(error) => return Some(NotReady::CredentialUnavailable { error }),
            }
        }
        if !missing.is_empty() {
            return Some(NotReady::MissingVars { vars: missing });
        }

        if self.oauth.is_some() {
            let status = crate::security::mcp_oauth::store::status(credential_key);
            match status.state.as_str() {
                "needs_auth" => return Some(NotReady::NeedsAuth),
                "error" => {
                    return Some(NotReady::CredentialUnavailable {
                        error: status
                            .detail
                            .unwrap_or_else(|| "OAuth credential store unavailable".to_string()),
                    });
                }
                _ => {}
            }
        }

        None
    }
}
#[doc(hidden)]
pub struct AuthoredMcpServer {
    pub config: McpServerConfig,
    pub pack_id: Option<String>,
    service_pack: Option<String>,
}

impl AuthoredMcpServer {
    fn shadowing(
        config: McpServerConfig,
        shadowed: Option<&AuthoredMcpServer>,
    ) -> AuthoredMcpServer {
        let service_pack = shadowed
            .filter(|shadowed| {
                config.transport == MACHINE_SERVICE_TRANSPORT
                    && shadowed.config.service == config.service
            })
            .and_then(|shadowed| shadowed.service_pack.clone());
        AuthoredMcpServer {
            config,
            pack_id: None,
            service_pack,
        }
    }

    fn service_key(&self) -> Option<MachineServiceKey> {
        MachineServiceKey::new(
            self.service_pack.as_deref()?,
            self.config.service.as_deref()?,
        )
        .ok()
    }
}

fn machine_service_verdict(
    config_dir: &Path,
    service_pack: Option<&str>,
    config: &McpServerConfig,
    machines: &MachineServiceSnapshot,
) -> Option<NotReady> {
    let Some(pack) = service_pack else {
        return Some(NotReady::MachineServiceInvalid {
            error: "no installed pack ships this entry, so `service` names nothing".to_string(),
        });
    };
    match super::machine_services::machine_service_entry(config_dir, pack, config) {
        Ok(key) => machines.not_ready(&key),
        Err(error) => Some(NotReady::MachineServiceInvalid { error }),
    }
}

#[doc(hidden)]
pub fn authored_mcp_servers(
    config_dir: &Path,
    project: Option<&HashMap<String, McpServerConfig>>,
) -> HashMap<String, AuthoredMcpServer> {
    let mut servers: HashMap<String, AuthoredMcpServer> =
        super::pack::mcp::load_pack_mcp_servers(config_dir)
            .into_iter()
            .map(|(name, entry)| {
                let service_pack = (entry.config.transport == MACHINE_SERVICE_TRANSPORT)
                    .then(|| entry.pack_id.clone());
                (
                    name,
                    AuthoredMcpServer {
                        config: entry.config,
                        pack_id: Some(entry.pack_id),
                        service_pack,
                    },
                )
            })
            .collect();
    for (name, config) in load_settings_mcp_servers(config_dir) {
        let entry = AuthoredMcpServer::shadowing(config, servers.get(&name));
        servers.insert(name, entry);
    }
    overlay_project_servers(&mut servers, project);
    servers.retain(|_, entry| entry.config.enabled);
    servers
}

fn overlay_project_servers(
    servers: &mut HashMap<String, AuthoredMcpServer>,
    project: Option<&HashMap<String, McpServerConfig>>,
) {
    for (name, config) in project.into_iter().flatten() {
        let entry = AuthoredMcpServer::shadowing(config.clone(), servers.get(name));
        servers.insert(name.clone(), entry);
    }
}

// WHY: an agent can install a pack without the operator, so a listed name never means a pack's
// server, except a machine service, which only a pack bundled with Cairn can provide.
fn within_reach(
    reach: &AgentReach,
    name: &str,
    authored: &McpServerConfig,
    pack_id: Option<&str>,
) -> bool {
    let machine_service = authored.transport == MACHINE_SERVICE_TRANSPORT;
    reach.mcp_servers.admits(name)
        && !(machine_service && reach.is_relay_only())
        && (machine_service || pack_id.is_none() || reach.mcp_servers.is_every())
}

#[doc(hidden)]
pub fn prompt_mcp_servers(
    reach: &AgentReach,
    config_dir: &Path,
    project: Option<&HashMap<String, McpServerConfig>>,
    machines: &MachineServiceSnapshot,
) -> HashMap<String, McpServerConfig> {
    let mut servers = authored_mcp_servers(config_dir, project);
    servers
        .retain(|name, entry| within_reach(reach, name, &entry.config, entry.pack_id.as_deref()));
    prompt_ready_servers(servers, machines)
}

fn prompt_ready_servers(
    servers: HashMap<String, AuthoredMcpServer>,
    machines: &MachineServiceSnapshot,
) -> HashMap<String, McpServerConfig> {
    servers
        .into_iter()
        .filter(|(_, entry)| {
            entry.config.enabled
                && (entry.config.transport != MACHINE_SERVICE_TRANSPORT
                    || entry
                        .service_key()
                        .is_some_and(|key| !machines.ready_on(&key).is_empty()))
        })
        .map(|(name, entry)| (name, entry.config))
        .collect()
}

pub struct ResolvedMcpServer {
    pub config: McpServerConfig,
    pub authored: McpServerConfig,
    pub(crate) pack_id: Option<String>,
    service_pack: Option<String>,
}

impl ResolvedMcpServer {
    pub fn service_key(&self) -> Option<MachineServiceKey> {
        if self.config.transport != MACHINE_SERVICE_TRANSPORT {
            return None;
        }
        MachineServiceKey::new(
            self.service_pack.as_deref()?,
            self.config.service.as_deref()?,
        )
        .ok()
    }

    pub fn is_within(&self, reach: &AgentReach, name: &str) -> bool {
        within_reach(reach, name, &self.authored, self.pack_id.as_deref())
    }

    pub fn owner(&self) -> String {
        match &self.pack_id {
            Some(pack_id) => format!("pack:{pack_id}"),
            None => "user".to_string(),
        }
    }
}

pub fn resolve_mcp_server_entries(
    config_dir: &Path,
    project: Option<&HashMap<String, McpServerConfig>>,
    machines: &MachineServiceSnapshot,
) -> HashMap<String, ResolvedMcpServer> {
    authored_mcp_servers(config_dir, project)
        .into_iter()
        .filter_map(|(name, entry)| {
            let mut config = entry.config.clone();
            if entry.config.transport == MACHINE_SERVICE_TRANSPORT {
                if let Some(reason) = machine_service_verdict(
                    config_dir,
                    entry.service_pack.as_deref(),
                    &entry.config,
                    machines,
                ) {
                    log::debug!(
                        "Withholding MCP server `{name}` from connections: {}",
                        reason.summary()
                    );
                    return None;
                }
                if let Some(key) = entry.service_key() {
                    if let Some((view, launch)) = machines.host_launch(&key) {
                        config = fleet_stdio(&entry.config, &key, view, launch);
                    }
                }
            } else if let Some(pack_id) = &entry.pack_id {
                if let Some(reason) = entry
                    .config
                    .readiness(&cairn_config::mcp_servers::credential_key(&name, None))
                {
                    log::debug!(
                        "Withholding MCP server `{name}` from connections: provided by pack `{pack_id}` and not ready ({})",
                        reason.summary()
                    );
                    return None;
                }
            }
            Some((
                name,
                ResolvedMcpServer {
                    config,
                    authored: entry.config,
                    pack_id: entry.pack_id,
                    service_pack: entry.service_pack,
                },
            ))
        })
        .collect()
}

pub fn fleet_launch_config(
    config_dir: &Path,
    project: Option<&HashMap<String, McpServerConfig>>,
    name: &str,
    machines: &MachineServiceSnapshot,
) -> Option<McpServerConfig> {
    let entry = resolve_mcp_server_entries(config_dir, project, machines).remove(name)?;
    (entry.authored.transport == MACHINE_SERVICE_TRANSPORT
        && entry.config.transport != MACHINE_SERVICE_TRANSPORT)
        .then_some(entry.config)
}

fn fleet_stdio(
    authored: &McpServerConfig,
    key: &MachineServiceKey,
    view: &super::machine_services::InstanceView,
    launch: &cairn_fleet::project_services::declaration::NativeLaunch,
) -> McpServerConfig {
    use cairn_fleet::project_services::declaration::LaunchSource;
    let mut config = authored.clone();
    config.transport = "stdio".to_string();
    config.command = Some(launch.program.clone());
    config.args = launch.args.clone();
    config.service = None;
    config.fleet_launch = Some(FleetLaunchMark {
        service_key: key.to_string(),
        machine: view.machine.clone(),
        overridden: launch.source == LaunchSource::Override,
        credential_floor: launch.sandbox_mode
            == cairn_common::executor_protocol::ProcessSandboxMode::CredentialFloor,
        set_by_json: view
            .set_by
            .as_ref()
            .and_then(|set_by| serde_json::to_string(set_by).ok()),
    });
    config
}

pub fn machine_service_entry_named(
    config_dir: &Path,
    project: Option<&HashMap<String, McpServerConfig>>,
    name: &str,
) -> Option<Result<MachineServiceKey, String>> {
    let entry = authored_mcp_servers(config_dir, project).remove(name)?;
    if entry.config.transport != MACHINE_SERVICE_TRANSPORT {
        return None;
    }
    Some(match entry.service_pack.as_deref() {
        None => Err("no installed pack ships this entry, so `service` names nothing".to_string()),
        Some(pack) => {
            match super::machine_services::machine_service_entry(config_dir, pack, &entry.config) {
                Ok(key) if super::machine_services::is_fleet(config_dir, &key) => return None,
                reached => reached,
            }
        }
    })
}

pub fn machine_service_server_names(
    config_dir: &Path,
    project: Option<&HashMap<String, McpServerConfig>>,
) -> BTreeMap<MachineServiceKey, Vec<String>> {
    let mut names: BTreeMap<MachineServiceKey, Vec<String>> = BTreeMap::new();
    for (name, entry) in authored_mcp_servers(config_dir, project) {
        if entry.config.transport != MACHINE_SERVICE_TRANSPORT {
            continue;
        }
        if let Some(key) = entry
            .service_key()
            .filter(|key| !super::machine_services::is_fleet(config_dir, key))
        {
            names.entry(key).or_default().push(name);
        }
    }
    for list in names.values_mut() {
        list.sort();
    }
    names
}

pub(crate) fn offering_pack(config_dir: &Path, name: &str) -> Option<(String, String)> {
    let resource_dir = cairn_packs::source_dir(config_dir)?;
    cairn_packs::discover_available_packs(&resource_dir)
        .into_iter()
        .filter(|manifest| {
            cairn_packs::lock::read_lock(config_dir, &manifest.id).is_none()
                || cairn_packs::lock::is_uninstalled(config_dir, &manifest.id)
        })
        .find(|manifest| {
            manifest
                .mcp_source()
                .and_then(|path| cairn_packs::mcp::parse_pack_mcp_file(&path).ok())
                .is_some_and(|file| file.servers.contains_key(name))
        })
        .map(|manifest| (manifest.id, manifest.name))
}

pub fn unknown_server_refusal<'a>(
    config_dir: &Path,
    server: &str,
    configured: impl IntoIterator<Item = &'a str>,
) -> String {
    if let Some((id, pack)) = offering_pack(config_dir, server) {
        return format!(
            "MCP server '{server}' is provided by the {pack} pack, which is not installed. \
             Install it from Library › Browse (`cairn://packs/{id}`)."
        );
    }
    let mut names: Vec<&str> = configured.into_iter().collect();
    names.sort_unstable();
    let configured = if names.is_empty() {
        "(none configured)".to_string()
    } else {
        names.join(", ")
    };
    format!(
        "Unknown MCP server '{server}'. Configured servers: {configured}. \
         Add it under `mcpServers` in ~/.cairn/settings.yaml or the project's .cairn/config.yaml."
    )
}

pub fn load_settings_mcp_servers(config_dir: &Path) -> HashMap<String, McpServerConfig> {
    super::settings::load_settings_file(config_dir)
        .ok()
        .and_then(|f| f.mcp_servers)
        .unwrap_or_default()
}

pub fn load_workspace_mcp_servers(config_dir: &Path) -> HashMap<String, McpServerConfig> {
    let mut servers: HashMap<String, McpServerConfig> =
        super::pack::mcp::load_pack_mcp_servers(config_dir)
            .into_iter()
            .map(|(name, entry)| (name, entry.config))
            .collect();
    servers.extend(load_settings_mcp_servers(config_dir));
    servers
}

pub fn workspace_mcp_entries(
    config_dir: &Path,
    machines: &MachineServiceSnapshot,
) -> BTreeMap<String, WorkspaceMcpEntry> {
    let mut entries = BTreeMap::new();
    let workspace = load_settings_mcp_servers(config_dir);
    let pack_layer = super::pack::mcp::load_pack_mcp_servers(config_dir);

    for (name, entry) in &pack_layer {
        if workspace.contains_key(name) {
            continue;
        }
        let name = name.clone();
        let entry = entry.clone();
        let not_ready = if entry.config.transport == MACHINE_SERVICE_TRANSPORT {
            machine_service_verdict(config_dir, Some(&entry.pack_id), &entry.config, machines)
        } else {
            entry
                .config
                .readiness(&cairn_config::mcp_servers::credential_key(&name, None))
        };
        let setup = match &not_ready {
            Some(NotReady::MissingVars { vars }) => entry.requirements(vars),
            _ => Vec::new(),
        };
        entries.insert(
            name,
            WorkspaceMcpEntry {
                config: entry.config,
                origin: format!("pack:{}", entry.pack_id),
                not_ready,
                setup,
            },
        );
    }

    for (name, config) in workspace {
        let not_ready = (config.transport == MACHINE_SERVICE_TRANSPORT)
            .then(|| {
                let service_pack = pack_layer
                    .get(&name)
                    .filter(|shadowed| shadowed.config.service == config.service)
                    .map(|shadowed| shadowed.pack_id.as_str());
                machine_service_verdict(config_dir, service_pack, &config, machines)
            })
            .flatten();
        entries.insert(
            name,
            WorkspaceMcpEntry {
                config,
                origin: "workspace".to_string(),
                not_ready,
                setup: Vec::new(),
            },
        );
    }

    entries
}

pub fn load_project_mcp_servers(
    config_dir: &Path,
    project: &ProjectSourceContext,
) -> Result<HashMap<String, McpServerConfig>, String> {
    Ok(project
        .live_config(config_dir)?
        .settings()?
        .mcp_servers
        .unwrap_or_default())
}

pub fn project_mcp_servers_in_force(
    config_dir: &Path,
    project: Option<&ProjectSourceContext>,
) -> Result<HashMap<String, McpServerConfig>, String> {
    let Some(project) = project else {
        return Ok(HashMap::new());
    };
    if super::project_settings::untrusted_checkout(&project.source()).is_some() {
        return Ok(HashMap::new());
    }
    Ok(project
        .live_config(config_dir)?
        .settings_in_force()?
        .mcp_servers
        .unwrap_or_default())
}

pub fn unreadable_project_config_refusal(error: &str) -> String {
    format!(
        "External MCP servers are unavailable because this project's config could not be read, \
         so Cairn cannot tell which server a name means: {error}"
    )
}

pub fn upsert_workspace_mcp_server(
    config_dir: &Path,
    name: &str,
    config: &McpServerConfig,
) -> Result<(), String> {
    super::settings::mutate_workspace_settings(config_dir, "cairn: update mcp servers", |root| {
        upsert_mcp_server(root, name, config)
    })?;
    mcp_configuration_changed();
    Ok(())
}

pub fn mcp_configuration_changed() {
    crate::operator_requests::republish::signal(
        crate::operator_requests::republish::FactsInput::SecretSlots,
    );
}

pub fn delete_workspace_mcp_server(config_dir: &Path, name: &str) -> Result<(), String> {
    super::pack::note_removed_item(config_dir, super::pack::PackItemKind::Mcp, name);
    delete_workspace_mcp_shadow(config_dir, name)
}

pub fn delete_workspace_mcp_shadow(config_dir: &Path, name: &str) -> Result<(), String> {
    super::settings::mutate_workspace_settings(config_dir, "cairn: update mcp servers", |root| {
        delete_mcp_server(root, name);
        Ok(())
    })?;
    mcp_configuration_changed();
    Ok(())
}

pub fn upsert_project_mcp_server(
    orch: &crate::orchestrator::Orchestrator,
    project: &cairn_core_base::project_source_context::ProjectSourceContext,
    principal: Option<&cairn_common::identity::PrincipalRef>,
    name: &str,
    config: &McpServerConfig,
) -> Result<(), String> {
    if !project.is_workspace() {
        return upsert_in_tree_mcp_server(&orch.config_dir, project, name, config);
    }
    publish_workspace_mcp_servers(orch, project, principal, |servers| {
        servers.insert(name.to_string(), config.clone());
    })
}

pub fn delete_project_mcp_server(
    orch: &crate::orchestrator::Orchestrator,
    project: &cairn_core_base::project_source_context::ProjectSourceContext,
    principal: Option<&cairn_common::identity::PrincipalRef>,
    name: &str,
) -> Result<(), String> {
    if !project.is_workspace() {
        return delete_in_tree_mcp_server(&orch.config_dir, project, name);
    }
    publish_workspace_mcp_servers(orch, project, principal, |servers| {
        servers.remove(name);
    })
}

fn publish_workspace_mcp_servers(
    orch: &crate::orchestrator::Orchestrator,
    project: &cairn_core_base::project_source_context::ProjectSourceContext,
    principal: Option<&cairn_common::identity::PrincipalRef>,
    edit: impl FnOnce(&mut HashMap<String, McpServerConfig>),
) -> Result<(), String> {
    let principal = principal.ok_or(
        "Refused: this project's configuration is held in the workspace config store, which \
         records who changed it, and this request carries no authenticated identity. Nothing \
         changed.",
    )?;
    let prepared =
        super::project_settings::prepare_project_settings(&project.source(), |settings| {
            let mut servers = settings.mcp_servers.take().unwrap_or_default();
            edit(&mut servers);
            settings.mcp_servers = (!servers.is_empty()).then_some(servers);
            Ok(())
        })
        .map_err(|error| error.to_string())?;
    crate::projects::default_branch::publish_workspace_settings(orch, project, principal, prepared)
}

fn upsert_in_tree_mcp_server(
    config_dir: &Path,
    project: &ProjectSourceContext,
    name: &str,
    config: &McpServerConfig,
) -> Result<(), String> {
    if let Some(staged) =
        cairn_core_base::operator_save::staged_settings_checkout(config_dir, project, None)?
    {
        let path = super::project_source::live_config_path(&staged);
        return upsert_mcp_server_in_file(&path, PROJECT_HEADER, name, config);
    }
    let project_path = project.checkout.as_path();
    let path = super::project_source::live_config_path(project_path);
    super::ensure_project_config_write_allowed(Some(project_path))?;
    upsert_mcp_server_in_file(&path, PROJECT_HEADER, name, config)?;
    super::commit_and_maybe_push(
        std::slice::from_ref(&path),
        "cairn: update mcp servers",
        None,
    );
    mcp_configuration_changed();
    Ok(())
}

fn delete_in_tree_mcp_server(
    config_dir: &Path,
    project: &ProjectSourceContext,
    name: &str,
) -> Result<(), String> {
    if let Some(staged) =
        cairn_core_base::operator_save::staged_settings_checkout(config_dir, project, None)?
    {
        let path = super::project_source::live_config_path(&staged);
        return delete_mcp_server_from_file(&path, PROJECT_HEADER, name);
    }
    let project_path = project.checkout.as_path();
    let path = super::project_source::live_config_path(project_path);
    super::ensure_project_config_write_allowed(Some(project_path))?;
    delete_mcp_server_from_file(&path, PROJECT_HEADER, name)?;
    super::commit_and_maybe_push(
        std::slice::from_ref(&path),
        "cairn: update mcp servers",
        None,
    );
    mcp_configuration_changed();
    Ok(())
}

const PROJECT_HEADER: &str = "# Cairn Project Configuration";

const MACHINE_SERVICE_LABEL: &str = "(machine service)";

const MCP_SECTION_INTRO: &str = "## MCP Servers\n\n\
         External MCP servers reachable through the `cairn://mcp` gateway. Invoke a tool with \
         run {target:\"cairn://mcp/<server>/<tool>\", payload:{args_json:{...}}}; read \
         `cairn://mcp/<server>` for tools and argument schemas. Readiness is not checked \
         here; that read connects and reports it.\n\n";

pub(crate) fn without_machine_services(prompt: &str) -> String {
    let kept: String = prompt
        .split_inclusive('\n')
        .filter(|line| !(line.starts_with("- **") && line.contains(MACHINE_SERVICE_LABEL)))
        .collect();
    match kept.split_once(MCP_SECTION_INTRO) {
        Some((before, after)) if !after.starts_with("- **") => {
            format!("{}{after}", before.strip_suffix("\n\n").unwrap_or(before))
        }
        _ => kept,
    }
}

#[doc(hidden)]
pub fn render_mcp_affordance_block(servers: &HashMap<String, McpServerConfig>) -> Option<String> {
    if servers.is_empty() {
        return None;
    }
    let mut names: Vec<&String> = servers.keys().collect();
    names.sort();

    let mut out = String::from(MCP_SECTION_INTRO);
    for name in names {
        let transport = &servers[name].transport;
        if transport == crate::config::mcp_servers::MACHINE_SERVICE_TRANSPORT {
            out.push_str(&format!(
                "- **{name}** {MACHINE_SERVICE_LABEL} — read `cairn://mcp/{name}` for the machines that \
                 serve it and their tools; choose one with run's executor selector\n"
            ));
            continue;
        }
        out.push_str(&format!(
            "- **{name}** ({transport}) — read `cairn://mcp/{name}` for its tools\n"
        ));
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::super::project_source::ProjectConfigSource;
    use super::*;
    use tempfile::TempDir;

    fn in_tree(checkout: &Path) -> cairn_core_base::project_source_context::ProjectSourceContext {
        cairn_core_base::project_source_context::ProjectSourceContext {
            project_id: "p".into(),
            project_key: "demo".into(),
            checkout: checkout.to_path_buf(),
            workspace: None,
            stored_default_branch: None,
        }
    }

    fn axon_config() -> McpServerConfig {
        McpServerConfig {
            transport: "stdio".to_string(),
            command: Some("/opt/homebrew/bin/axon".to_string()),
            args: vec!["mcp".to_string()],
            env: HashMap::new(),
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

    fn git_init(path: &Path) {
        assert!(crate::env::git()
            .args(["init", "-b", "main", "-q"])
            .current_dir(path)
            .status()
            .unwrap()
            .success());
    }

    fn git_bare(path: &Path) {
        assert!(crate::env::git()
            .args(["init", "-b", "main", "--bare", "-q"])
            .current_dir(path)
            .status()
            .unwrap()
            .success());
    }

    fn git_set_origin(repo: &Path, origin: &Path) {
        assert!(crate::env::git()
            .args(["remote", "add", "origin"])
            .arg(origin)
            .current_dir(repo)
            .status()
            .unwrap()
            .success());
    }

    fn git_status(path: &Path) -> String {
        let out = crate::env::git()
            .args(["status", "--porcelain"])
            .current_dir(path)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn git_commit_count(path: &Path) -> usize {
        let out = crate::env::git()
            .args(["rev-list", "--count", "HEAD"])
            .current_dir(path)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse()
            .unwrap_or(0)
    }

    fn origin_has_branch(origin: &Path, branch: &str) -> bool {
        crate::env::git()
            .args(["rev-parse", "--verify", "--quiet"])
            .arg(format!("refs/heads/{branch}"))
            .current_dir(origin)
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    #[test]
    fn workspace_mcp_writes_commit_scoped() {
        let temp = TempDir::new().unwrap();
        let home = temp.path();
        git_init(home);
        std::fs::write(home.join("unrelated.txt"), "dirty").unwrap();

        upsert_workspace_mcp_server(home, "axon", &axon_config()).unwrap();

        delete_workspace_mcp_server(home, "axon").unwrap();

        assert_eq!(git_commit_count(home), 2);
        let status = git_status(home);
        assert!(status.contains("unrelated.txt"));
        assert!(!status.contains("settings.yaml"));
    }

    #[test]
    fn project_mcp_writes_refuse_without_mutation_commit_or_push() {
        let temp = TempDir::new().unwrap();
        let origin = temp.path().join("origin.git");
        std::fs::create_dir_all(&origin).unwrap();
        git_bare(&origin);
        let proj = temp.path().join("proj");
        std::fs::create_dir_all(proj.join(".cairn")).unwrap();
        git_init(&proj);
        git_set_origin(&proj, &origin);

        let path = super::super::project_source::live_config_path(&proj);
        let original = "mcpServers:\n  axon:\n    command: original\n";
        std::fs::write(&path, original).unwrap();
        let before = git_status(&proj);
        upsert_in_tree_mcp_server(&proj, &in_tree(&proj), "axon", &axon_config()).unwrap_err();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        delete_in_tree_mcp_server(&proj, &in_tree(&proj), "axon").unwrap_err();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        assert_eq!(git_status(&proj), before);
        assert_eq!(git_commit_count(&proj), 0);
        assert!(!origin_has_branch(&origin, "main"));
    }

    #[test]
    fn upsert_then_load_and_delete_roundtrip() {
        let ws = TempDir::new().unwrap();
        assert!(load_workspace_mcp_servers(ws.path()).is_empty());

        upsert_workspace_mcp_server(ws.path(), "axon", &axon_config()).unwrap();
        let loaded = load_workspace_mcp_servers(ws.path());
        assert_eq!(loaded.len(), 1);
        assert_eq!(
            loaded["axon"].command.as_deref(),
            Some("/opt/homebrew/bin/axon")
        );
        assert_eq!(loaded["axon"].args, vec!["mcp"]);

        let mut updated = axon_config();
        updated.args = vec!["mcp".to_string(), "--verbose".to_string()];
        upsert_workspace_mcp_server(ws.path(), "axon", &updated).unwrap();
        let loaded = load_workspace_mcp_servers(ws.path());
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded["axon"].args, vec!["mcp", "--verbose"]);

        delete_workspace_mcp_server(ws.path(), "axon").unwrap();
        assert!(load_workspace_mcp_servers(ws.path()).is_empty());
        let raw =
            std::fs::read_to_string(super::super::settings::get_settings_path(ws.path())).unwrap();
        assert!(!raw.contains("mcpServers"));
    }

    #[test]
    fn delete_missing_server_is_ok() {
        let ws = TempDir::new().unwrap();
        delete_workspace_mcp_server(ws.path(), "nope").unwrap();
        upsert_workspace_mcp_server(ws.path(), "axon", &axon_config()).unwrap();
        delete_workspace_mcp_server(ws.path(), "nope").unwrap();
        assert_eq!(load_workspace_mcp_servers(ws.path()).len(), 1);
    }

    #[test]
    fn project_upsert_and_delete_edit_dotcairn_config() {
        let proj = TempDir::new().unwrap();
        let config_path = super::super::project_source::live_config_path(proj.path());

        upsert_in_tree_mcp_server(proj.path(), &in_tree(proj.path()), "axon", &axon_config())
            .unwrap();
        let loaded = load_project_mcp_servers(proj.path(), &in_tree(proj.path())).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(
            loaded["axon"].command.as_deref(),
            Some("/opt/homebrew/bin/axon")
        );

        delete_in_tree_mcp_server(proj.path(), &in_tree(proj.path()), "axon").unwrap();
        let raw = std::fs::read_to_string(&config_path).unwrap();
        assert!(!raw.contains("mcpServers"));
    }

    #[test]
    fn project_edit_preserves_other_project_keys_verbatim() {
        let proj = TempDir::new().unwrap();
        let config_path = super::super::project_source::live_config_path(proj.path());
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(
            &config_path,
            "# Cairn Project Configuration\ndefaultBranch: develop\nsetupCommands:\n  - npm install\n",
        )
        .unwrap();

        upsert_in_tree_mcp_server(proj.path(), &in_tree(proj.path()), "axon", &axon_config())
            .unwrap();

        let raw = std::fs::read_to_string(&config_path).unwrap();
        assert!(raw.contains("defaultBranch: develop"));
        assert!(raw.contains("npm install"));
        assert!(raw.contains("axon"));
        let loaded = super::super::project_settings::load_project_settings_read_only(
            &ProjectConfigSource::InTree {
                checkout: proj.path(),
            },
        );
        assert_eq!(loaded.default_branch.as_deref(), Some("develop"));
        assert!(loaded.mcp_servers.unwrap().contains_key("axon"));
    }

    #[test]
    fn edit_preserves_other_settings_keys_verbatim() {
        let ws = TempDir::new().unwrap();
        let path = super::super::settings::get_settings_path(ws.path());
        std::fs::write(
            &path,
            "# Cairn Workspace Settings\nlogLevel: verbose\nmergeType: rebase\n",
        )
        .unwrap();

        upsert_workspace_mcp_server(ws.path(), "axon", &axon_config()).unwrap();

        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(raw.contains("logLevel: verbose"));
        assert!(raw.contains("mergeType: rebase"));
        assert!(raw.contains("axon"));
        assert!(!raw.contains("maxThinkingTokens"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn workspace_mcp_writes_and_model_overlay_follow_the_store() {
        use cairn_common::identity::PrincipalRef;
        use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
        use cairn_core_base::project_source_context::ProjectSourceContext;

        let fixture = crate::projects::default_branch::testing::unversioned_fixture().await;
        let orch = &fixture.orch;
        let principal = PrincipalRef::Agent {
            node: "cairn://p/demo/1/1/builder".into(),
            run_id: Some("r".into()),
        };
        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        orch.db
            .local
            .execute(
                "UPDATE projects SET config_source = 'workspace' WHERE id = 'p'",
                (),
            )
            .await
            .unwrap();
        let tree = super::super::project_source::live_config_path(&fixture.repo);
        std::fs::create_dir_all(tree.parent().unwrap()).unwrap();
        let planted = "mcpServers:\n  planted:\n    command: planted\nbackends:\n  claude:\n    xl: {model: haiku}\n";
        std::fs::write(&tree, planted).unwrap();
        let context = || {
            ProjectSourceContext::load_in_blocking(&orch.db.local, &orch.config_dir, "p").unwrap()
        };

        let before = store.snapshot().unwrap().sha().to_string();
        let unattributed =
            upsert_project_mcp_server(orch, &context(), None, "axon", &axon_config());
        assert!(unattributed.unwrap_err().contains("Refused"));
        assert_eq!(store.snapshot().unwrap().sha(), before);

        upsert_project_mcp_server(orch, &context(), Some(&principal), "axon", &axon_config())
            .unwrap();
        let after = store.snapshot().unwrap();
        assert_ne!(after.sha(), before);
        let author = std::process::Command::new("git")
            .args(["log", "-1", "--format=%B", after.sha()])
            .current_dir(after.repo_path())
            .output()
            .unwrap();
        let message = String::from_utf8(author.stdout).unwrap();
        assert!(message.contains("cairn://p/demo/1/1/builder"), "{message}");
        assert_eq!(std::fs::read_to_string(&tree).unwrap(), planted);
        let servers = load_project_mcp_servers(&orch.config_dir, &context()).unwrap();
        assert!(servers.contains_key("axon"));
        assert!(!servers.contains_key("planted"));
        let in_force = project_mcp_servers_in_force(&orch.config_dir, Some(&context())).unwrap();
        let resolved = authored_mcp_servers(orch.config_dir.as_path(), Some(&in_force));
        assert!(resolved.contains_key("axon") && !resolved.contains_key("planted"));

        delete_project_mcp_server(orch, &context(), Some(&principal), "axon").unwrap();
        assert!(load_project_mcp_servers(&orch.config_dir, &context())
            .unwrap()
            .is_empty());

        std::fs::write(
            orch.config_dir.join("settings.yaml"),
            "enabledProviders: [claude, codex]\ntiers: [sm, md, lg, xl]\nbackends:\n  claude:\n    xl: {model: fable}\n",
        )
        .unwrap();
        orch.migrate_models().unwrap();
        let xl = |models: &cairn_config::allotment::ModelsConfig| -> Vec<String> {
            models
                .expand(
                    &[cairn_config::allotment::AllotmentEntry::Pool("xl".into())],
                    &cairn_config::allotment::unplaced,
                )
                .unwrap()
                .candidates
                .iter()
                .map(|candidate| cairn_config::allotment::model_ref(&candidate.model))
                .collect()
        };
        let commit = |model: &str| {
            let head = store.snapshot().unwrap().sha().to_string();
            store
                .transaction(
                    &head,
                    &principal,
                    "test",
                    &[StoreEffect::Write {
                        path: "config.yaml".into(),
                        bytes: format!("backends:\n  claude:\n    xl: {{model: {model}}}\n")
                            .into_bytes(),
                    }],
                )
                .unwrap();
        };
        commit("opus");
        assert_eq!(
            xl(&orch.effective_models(Some("p")).unwrap()),
            ["claude/opus"]
        );
        commit("sonnet");
        assert_eq!(
            xl(&orch.effective_models(Some("p")).unwrap()),
            ["claude/sonnet"]
        );
    }

    #[test]
    fn enabled_true_is_omitted_when_serialized() {
        let mut disabled = axon_config();
        disabled.enabled = false;
        let yaml = serde_yaml::to_string(&disabled).unwrap();
        assert!(yaml.contains("enabled: false"));
    }
}
