use cairn_common::identity::PrincipalRef;
use cairn_config::library::{located, LibraryRoots, Origin};
use std::path::{Path, PathBuf};

use crate::config::{agents as config_agents, ConfigResult};
use crate::models::{AgentConfig, CreateAgentConfig, UpdateAgentConfig};

use super::config_resource::{self, merge_optional, scope_origin, ConfigResource};
use super::Orchestrator;

fn file_agent_to_config(
    agent: config_agents::FileAgent,
    workspace_id: Option<String>,
    project_id: Option<String>,
    now: i64,
) -> AgentConfig {
    let now = now as i32;
    AgentConfig {
        classification: agent.classification(),
        read_only: agent.read_only,
        id: agent.id,
        name: agent.name,
        description: agent.description,
        prompt: agent.prompt,
        models: agent.models,
        workspace_id,
        project_id,
        created_at: now,
        updated_at: now,
        skills: agent.skills,
        fence: agent.fence,
        network: agent.network,
        allowed_mcp_servers: agent.allowed_mcp_servers,
        icon: agent.icon,
        selection: None,
        extras: None,
    }
}

pub(crate) struct AgentResource;

impl ConfigResource for AgentResource {
    type Config = AgentConfig;
    type File = config_agents::FileAgent;
    type CreateInput = CreateAgentConfig;
    type UpdateInput = UpdateAgentConfig;

    const ENTITY_TYPE: &'static str = "agent";
    const TABLE: &'static str = "agent_configs";
    const SUBDIR: &'static str = "agents";
    const LIBRARY_KIND: cairn_config::library::LibraryKind =
        cairn_config::library::LibraryKind::Agent;

    fn list_files(roots: &LibraryRoots) -> Result<Vec<ConfigResult<Self::File>>, String> {
        let mut agents = config_agents::list_agents(roots)?;
        for worker in cairn_domain::SystemWorker::ALL {
            let id = worker.agent_id();
            if !agents
                .iter()
                .any(|entry| matches!(entry, ConfigResult::Ok(agent) if agent.id == id))
            {
                if let Ok(core) = config_agents::resolve_core_system_agent(roots, id) {
                    agents.push(ConfigResult::Ok(core.item));
                }
            }
        }
        Ok(agents)
    }

    fn extra_list_inputs(config_dir: &Path) -> Vec<PathBuf> {
        vec![cairn_config::agent_pins::pins_path(config_dir)]
    }

    fn get_file(roots: &LibraryRoots, id: &str) -> Result<Option<Self::File>, String> {
        if cairn_domain::AgentClassification::from_id(id)
            == cairn_domain::AgentClassification::System
        {
            return match config_agents::resolve_core_system_agent(roots, id) {
                Ok(core) => Ok(Some(core.item)),
                Err(error) if error.is_not_found() => Ok(None),
                Err(error) => Err(error.to_string()),
            };
        }
        config_agents::get_agent(roots, id)
    }

    fn locate(
        roots: &LibraryRoots,
        layer: &Origin,
        id: &str,
    ) -> Result<Option<(Origin, PathBuf)>, String> {
        located(config_agents::find_agent_in(roots, layer, id), |agent| {
            agent.file_path
        })
    }

    fn save_file(
        roots: &LibraryRoots,
        file: &Self::File,
        layer: Option<&Origin>,
    ) -> Result<PathBuf, String> {
        cairn_core_base::operator_save::with_agent_fence_gate(|gate| {
            config_agents::save_agent(roots, file, layer, gate)
        })
    }

    fn delete_file(roots: &LibraryRoots, id: &str) -> Result<Option<PathBuf>, String> {
        cairn_core_base::operator_save::with_agent_fence_gate(|gate| {
            config_agents::delete_agent(roots, id, Some(&scope_origin(roots)), gate)
        })
    }

    fn file_origin(file: &Self::File) -> Origin {
        file.origin.clone()
    }

    fn file_is_project_scoped(file: &Self::File) -> bool {
        file.is_project_scoped()
    }

    fn file_bundles(file: &Self::File) -> &[String] {
        &file.bundles
    }

    fn package_kind() -> crate::config::contextual_packages::ContextualPackageKind {
        crate::config::contextual_packages::ContextualPackageKind::Agent
    }

    fn to_config(
        file: Self::File,
        workspace_id: Option<String>,
        project_id: Option<String>,
        now: i64,
    ) -> Self::Config {
        file_agent_to_config(file, workspace_id, project_id, now)
    }

    fn config_name(cfg: &Self::Config) -> &str {
        &cfg.name
    }

    fn config_id(cfg: &Self::Config) -> String {
        cfg.id.clone()
    }

    fn create_id(input: &Self::CreateInput) -> String {
        input.id.clone()
    }

    fn create_input_scopes(input: &Self::CreateInput) -> (Option<String>, Option<String>) {
        (input.workspace_id.clone(), input.project_id.clone())
    }

    fn build_create_file(
        input: Self::CreateInput,
        id: String,
        origin: Origin,
        _now: i64,
    ) -> Self::File {
        config_agents::FileAgent {
            id,
            name: input.name,
            description: input.description,
            prompt: input.prompt,
            models: input.models,
            fence: input.fence.or_else(|| {
                Some(crate::models::Fence::from_legacy(
                    input.sandbox,
                    input.on_escape,
                ))
            }),
            network: input.network,
            allowed_mcp_servers: input.allowed_mcp_servers,
            skills: input.skills,
            hooks: None,
            icon: input.icon,
            bundles: Vec::new(),
            origin,
            file_path: PathBuf::new(),
            seed_budget_tokens: None,
            seed_eras: None,
            read_only: input.read_only,
            system: false,
        }
    }

    fn update_scope(
        existing: &Self::File,
        input: &Self::UpdateInput,
        _target_project_id: Option<&str>,
    ) -> (bool, Option<String>) {
        let is_project_scoped = match (&input.workspace_id, &input.project_id) {
            (Some(Some(_)), _) => false,
            (_, Some(Some(_))) => true,
            _ => existing.is_project_scoped(),
        };
        let project_id = match &input.project_id {
            Some(Some(pid)) => Some(pid.clone()),
            _ => None,
        };
        (is_project_scoped, project_id)
    }

    fn build_update_file(
        existing: &Self::File,
        input: Self::UpdateInput,
        _id: &str,
        new_origin: Origin,
        scope_changing: bool,
        _now: i64,
    ) -> Self::File {
        config_agents::FileAgent {
            id: existing.id.clone(),
            name: input.name.unwrap_or_else(|| existing.name.clone()),
            description: input
                .description
                .unwrap_or_else(|| existing.description.clone()),
            prompt: input.prompt.unwrap_or_else(|| existing.prompt.clone()),
            models: input.models.unwrap_or_else(|| existing.models.clone()),
            fence: merge_optional(&existing.fence, &input.fence),
            network: merge_optional(&existing.network, &input.network),
            allowed_mcp_servers: merge_optional(
                &existing.allowed_mcp_servers,
                &input.allowed_mcp_servers,
            ),
            skills: merge_optional(&existing.skills, &input.skills),
            hooks: existing.hooks.clone(),
            icon: merge_optional(&existing.icon, &input.icon),
            bundles: existing.bundles.clone(),
            origin: new_origin,
            file_path: if scope_changing {
                PathBuf::new()
            } else {
                existing.file_path.clone()
            },
            seed_budget_tokens: existing.seed_budget_tokens,
            seed_eras: existing.seed_eras,
            read_only: input.read_only.unwrap_or(existing.read_only),
            system: existing.system,
        }
    }

    fn cleanup_after_scope_change(existing: &Self::File, _dest_path: &Path) {
        if let Err(e) = std::fs::remove_file(&existing.file_path) {
            log::warn!(
                "Failed to delete old agent file {:?}: {}",
                existing.file_path,
                e
            );
        }
    }

    fn target_exists(layer_root: &Path, id: &str) -> bool {
        layer_root
            .join(Self::SUBDIR)
            .join(format!("{}.md", id))
            .exists()
    }

    fn build_scoped_copy(
        source: &Self::File,
        id: &str,
        origin: Origin,
        _workspace_id: Option<String>,
        _project_id: Option<String>,
        _now: i64,
    ) -> Self::File {
        config_agents::FileAgent {
            id: id.to_string(),
            name: source.name.clone(),
            description: source.description.clone(),
            prompt: source.prompt.clone(),
            models: source.models.clone(),
            fence: source.fence,
            network: source.network,
            allowed_mcp_servers: source.allowed_mcp_servers.clone(),
            skills: source.skills.clone(),
            hooks: source.hooks.clone(),
            icon: source.icon.clone(),
            bundles: source.bundles.clone(),
            origin,
            file_path: PathBuf::new(),
            seed_budget_tokens: None,
            seed_eras: None,
            read_only: source.read_only,
            system: source.system,
        }
    }

    fn post_save_copy(_source: &Self::File, _dest_path: &Path) -> Result<(), String> {
        Ok(())
    }

    fn primary_path(file: &Self::File) -> PathBuf {
        file.file_path.clone()
    }

    fn stage_paths(write_root: &Path, primary_path: &Path) -> Vec<PathBuf> {
        config_agents::agent_stage_paths(&LibraryRoots::workspace(write_root), primary_path)
    }
}

impl Orchestrator {
    pub fn list_agent_configs(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<AgentConfig>, String> {
        config_resource::list_configs::<AgentResource>(self, workspace_id, project_id)
    }

    pub fn get_agent_config(
        &self,
        id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<AgentConfig>, String> {
        config_resource::get_config::<AgentResource>(self, id, project_id)
    }

    pub fn create_agent_config(
        &self,
        input: CreateAgentConfig,
        principal: Option<&PrincipalRef>,
    ) -> Result<AgentConfig, String> {
        config_resource::create_config::<AgentResource>(self, input, principal)
    }

    pub fn update_agent_config(
        &self,
        id: &str,
        input: UpdateAgentConfig,
        target_project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<AgentConfig, String> {
        self.update_agent_config_in_layer(
            id,
            input,
            target_project_id,
            workspace_id,
            None,
            principal,
        )
    }

    pub fn update_agent_config_in_layer(
        &self,
        id: &str,
        input: UpdateAgentConfig,
        target_project_id: Option<&str>,
        workspace_id: Option<&str>,
        target_layer: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<AgentConfig, String> {
        config_resource::update_config::<AgentResource>(
            self,
            id,
            input,
            target_project_id,
            workspace_id,
            target_layer,
            principal,
        )
    }

    pub fn delete_agent_config(
        &self,
        id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<(), String> {
        config_resource::delete_config::<AgentResource>(
            self,
            id,
            project_id,
            workspace_id,
            principal,
        )
    }

    pub fn list_agents_for_context(&self, project_id: &str) -> Result<Vec<AgentConfig>, String> {
        config_resource::list_for_context::<AgentResource>(self, project_id)
    }

    pub fn copy_agent_config(
        &self,
        source_id: &str,
        source_project_id: Option<&str>,
        target_id: &str,
        target_project_id: Option<&str>,
        target_workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<AgentConfig, String> {
        config_resource::copy_config::<AgentResource>(
            self,
            source_id,
            source_project_id,
            target_id,
            target_project_id,
            target_workspace_id,
            principal,
        )
    }
}
