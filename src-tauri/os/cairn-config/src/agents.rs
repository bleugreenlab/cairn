use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use crate::agent_markdown::{
    agent_to_markdown, parse_agent_markdown_in, stated_reach, validate_agent_id,
    validate_system_flag, AgentExportData,
};
use crate::agent_pins::{self, AgentPin};
use crate::allotment::AllotmentEntry;
use crate::library::{
    self, LibraryItem, LibraryKind, LibraryRef, LibraryRoots, Listed, Origin, ResolveError,
    Resolved,
};
use crate::models::{AgentNetwork, AgentReach, Fence, McpReach};

pub use crate::agent_markdown::StatedReach;

use super::{id_from_path, ConfigResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileAgent {
    pub id: String,
    pub name: String,
    pub description: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<AllotmentEntry>,
    pub fence: Option<Fence>,
    #[serde(default)]
    pub network: Option<AgentNetwork>,
    #[serde(default)]
    pub allowed_mcp_servers: Option<Vec<String>>,
    pub skills: Option<Vec<String>>,
    pub hooks: Option<serde_json::Value>,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default)]
    pub bundles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_budget_tokens: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed_eras: Option<i32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
    #[serde(default)]
    pub system: bool,
    pub origin: Origin,
    pub file_path: PathBuf,
}

impl LibraryItem for FileAgent {
    fn library_id(&self) -> &str {
        &self.id
    }

    fn authority(&self) -> Map<String, Value> {
        let FileAgent {
            id: _,
            name: _,
            description: _,
            prompt: _,
            models,
            fence,
            network,
            allowed_mcp_servers,
            skills,
            hooks,
            icon: _,
            bundles: _,
            seed_budget_tokens,
            seed_eras,
            read_only: _,
            system: _,
            origin: _,
            file_path: _,
        } = self;
        let mut fields = Map::new();
        if let Some(fence) = fence {
            fields.insert(
                "fence".into(),
                serde_json::to_value(fence).unwrap_or(Value::Null),
            );
        }
        if let Some(network) = network {
            fields.insert(
                "network".into(),
                serde_json::to_value(network).unwrap_or(Value::Null),
            );
        }
        if let Some(allowed) = allowed_mcp_servers {
            fields.insert("allowedMcpServers".into(), json!(allowed));
        }
        if let Some(skills) = skills {
            fields.insert("skills".into(), json!(skills));
        }
        if !models.is_empty() {
            fields.insert(
                "models".into(),
                serde_json::to_value(models).unwrap_or(Value::Null),
            );
        }
        if let Some(hooks) = hooks {
            fields.insert("hooks".into(), hooks.clone());
        }
        if let Some(tokens) = seed_budget_tokens {
            fields.insert("seedBudgetTokens".into(), json!(tokens));
        }
        if let Some(eras) = seed_eras {
            fields.insert("seedEras".into(), json!(eras));
        }
        fields
    }
}

impl FileAgent {
    pub fn reach(&self) -> AgentReach {
        AgentReach::new(
            self.fence,
            self.network,
            self.allowed_mcp_servers.as_deref(),
        )
    }

    pub fn is_project_scoped(&self) -> bool {
        self.origin.is_project()
    }

    pub fn classification(&self) -> cairn_domain::AgentClassification {
        if self.system {
            return cairn_domain::AgentClassification::System;
        }
        cairn_domain::AgentClassification::from_id(&self.id)
    }

    pub fn agent_config(&self, project_id: &str) -> crate::models::AgentConfig {
        crate::models::AgentConfig {
            id: self.id.clone(),
            classification: self.classification(),
            read_only: self.read_only,
            name: self.name.clone(),
            description: self.description.clone(),
            prompt: self.prompt.clone(),
            models: self.models.clone(),
            workspace_id: (!self.origin.is_project()).then(|| "workspace".to_string()),
            project_id: self.origin.is_project().then(|| project_id.to_string()),
            created_at: 0,
            updated_at: 0,
            skills: self.skills.clone(),
            fence: self.fence,
            network: self.network,
            allowed_mcp_servers: self.allowed_mcp_servers.clone(),
            icon: self.icon.clone(),
            selection: None,
            extras: None,
        }
    }

    pub fn snapshot(&self) -> crate::models::AgentSnapshot {
        crate::models::AgentSnapshot {
            read_only: Some(self.read_only),
            edited_keys: Default::default(),
            id: self.id.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            prompt: self.prompt.clone(),
            models: self.models.clone(),
            selection: None,
            provider_account: None,
            skills: self.skills.clone(),
            seed_budget_tokens: self.seed_budget_tokens,
            seed_eras: self.seed_eras,
            fence: self.fence,
            network: self.network,
            allowed_mcp_servers: self.allowed_mcp_servers.clone(),
            sandbox: None,
            on_escape: None,
            extras: None,
            model: None,
            resolved_backend: None,
        }
    }
}

fn load_agent_in(dir: &Path, id: &str, origin: &Origin) -> Option<ConfigResult<FileAgent>> {
    library::load_matching(
        dir,
        id,
        |path| library::file_definition(path, "md"),
        |path| load_agent_file(&path, origin.clone()),
    )
}

fn enumerate_agents(
    dir: &Path,
    origin: &Origin,
) -> Result<Vec<(String, ConfigResult<FileAgent>)>, String> {
    let mut results = Vec::new();
    for entry in
        std::fs::read_dir(dir).map_err(|e| format!("Failed to read agents directory: {e}"))?
    {
        let path = entry
            .map_err(|e| format!("Failed to read directory entry: {e}"))?
            .path();
        if path.is_dir() || path.extension().and_then(|e| e.to_str()) != Some("md") {
            continue;
        }
        if let Some(id) = id_from_path(&path) {
            results.push((id, load_agent_file(&path, origin.clone())));
        }
    }
    Ok(results)
}

pub fn list_agent_rows(roots: &LibraryRoots) -> Result<Vec<Listed<FileAgent>>, String> {
    let pins = agent_pins::load_pins(&roots.workspace);
    Ok(roots
        .list(LibraryKind::Agent, enumerate_agents)?
        .into_iter()
        .map(|row| {
            row.map(|mut agent| {
                apply_pin(&pins, &mut agent);
                agent
            })
        })
        .collect())
}

pub fn list_agents(roots: &LibraryRoots) -> Result<Vec<ConfigResult<FileAgent>>, String> {
    Ok(library::active(list_agent_rows(roots)?))
}

fn apply_pin(pins: &agent_pins::AgentPins, agent: &mut FileAgent) {
    if let Some(pin) = pins.get(&agent.id) {
        pin.apply(agent);
    }
}

pub fn resolve_agent(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<Resolved<FileAgent>, ResolveError> {
    let reference = LibraryRef::parse(LibraryKind::Agent, reference).map_err(|error| {
        ResolveError::Invalid {
            path: PathBuf::new(),
            error,
            origin: None,
        }
    })?;
    let mut resolved = roots.resolve(LibraryKind::Agent, &reference, load_agent_in)?;
    apply_pin(&agent_pins::load_pins(&roots.workspace), &mut resolved.item);
    Ok(resolved)
}

pub fn find_agent_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileAgent>, ResolveError> {
    let mut found = roots.find_in(LibraryKind::Agent, layer, id, load_agent_in)?;
    apply_pin(&agent_pins::load_pins(&roots.workspace), &mut found.item);
    Ok(found)
}

pub fn resolve_core_system_agent(
    roots: &LibraryRoots,
    id: &str,
) -> Result<Resolved<FileAgent>, ResolveError> {
    let core = Origin::Pack { id: "core".into() };
    find_agent_in(roots, &core, id)
}

pub fn get_agent(roots: &LibraryRoots, id: &str) -> Result<Option<FileAgent>, String> {
    match resolve_agent(roots, id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub const RETIRED_AGENTS: &[(&str, RetiredAgent)] = &[
    ("build", RetiredAgent::Rename("agent")),
    ("lead-builder", RetiredAgent::Rename("agent")),
    ("pr-review", RetiredAgent::Rename("review")),
    ("lead", RetiredAgent::Refuse("use `agent` with `addons: [\"team\"]`")),
    ("task-planner", RetiredAgent::Refuse("use `agent` with `addons: [\"team\"]`")),
    ("executor", RetiredAgent::Refuse("use `agent` with `addons: [\"team\"]`")),
    ("planner", RetiredAgent::Refuse("use `addons: [\"plan\"]`")),
    ("plan", RetiredAgent::Refuse("use `explore`")),
    ("coordinator", RetiredAgent::Refuse("use `agent` with `addons: [\"coordinate\"]`, or a thread for standing base-branch work")),
    ("debug", RetiredAgent::Refuse("use `agent`")),
    ("report", RetiredAgent::Refuse("use `agent`, with `deliver: \"report\"` for a reporting issue")),
    ("investigate", RetiredAgent::Refuse("use `agent` with `skills: [\"investigate\"]`")),
    ("cairn-setup", RetiredAgent::Refuse("use `execution: {addons: [], review: false, skills: [\"setup\", \"project-config\"]}`")),
    ("proctor", RetiredAgent::NotFound),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetiredAgent {
    Rename(&'static str),
    Refuse(&'static str),
    NotFound,
}

pub fn retired_agent(reference: &str) -> Option<(&'static str, RetiredAgent)> {
    let normalized = reference.to_ascii_lowercase().replace(' ', "-");
    let id = match normalized.as_str() {
        "taskplanner" => "task-planner",
        id => id,
    };
    RETIRED_AGENTS.iter().copied().find(|(name, _)| *name == id)
}

#[derive(Debug)]
pub struct LaunchAgent {
    pub agent: FileAgent,
    pub adjustment: Option<String>,
}

pub fn resolve_launch_agent(roots: &LibraryRoots, reference: &str) -> Result<LaunchAgent, String> {
    let parsed = LibraryRef::parse(LibraryKind::Agent, reference)?;
    if let Some(agent) = get_agent(roots, reference)? {
        return Ok(LaunchAgent {
            agent,
            adjustment: None,
        });
    }
    let not_found = || format!("Agent config not found: {reference}");
    if !matches!(parsed, LibraryRef::Bare(_)) {
        return Err(not_found());
    }
    if let Some(agent) = list_agents(roots)?
        .into_iter()
        .find_map(|result| match result {
            ConfigResult::Ok(agent) if agent.name.eq_ignore_ascii_case(reference) => Some(agent),
            _ => None,
        })
    {
        return Ok(LaunchAgent {
            agent,
            adjustment: None,
        });
    }
    let policy = retired_agent(reference);
    if let Some((id, _)) = policy.filter(|(id, _)| !id.eq_ignore_ascii_case(reference)) {
        if let Some(agent) = get_agent(roots, id)? {
            return Ok(LaunchAgent {
                agent,
                adjustment: None,
            });
        }
    }
    match policy {
        Some((_, RetiredAgent::Rename(replacement))) => {
            let agent = resolve_agent(roots, replacement)
                .map_err(|error| format!("Cannot resolve replacement for '{reference}': {error}"))?
                .item;
            Ok(LaunchAgent {
                adjustment: Some(format!(
                    "Adjusted: agent '{reference}' now runs as '{}'.",
                    agent.id
                )),
                agent,
            })
        }
        Some((_, RetiredAgent::Refuse(replacement))) => {
            Err(format!("Agent '{reference}' is retired; {replacement}."))
        }
        _ => Err(not_found()),
    }
}

pub fn resolve_delegate_launch(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<LaunchAgent, String> {
    let launch = resolve_launch_agent(roots, reference)?;
    let agent = &launch.agent;
    if agent.classification() == cairn_domain::AgentClassification::System {
        return Err(format!(
            "Agent '{}' is a system agent and cannot be delegated to",
            agent.id
        ));
    }
    Ok(launch)
}

fn pack_version(roots: &LibraryRoots, pack: &str, id: &str) -> Result<FileAgent, String> {
    let reference = LibraryRef::Pack {
        pack: pack.to_string(),
        name: id.to_string(),
    };
    Ok(roots
        .resolve(LibraryKind::Agent, &reference, load_agent_in)?
        .item)
}

fn resolve_for_write(
    roots: &LibraryRoots,
    target: &Origin,
    id: &str,
    omitted: Option<&Origin>,
) -> Option<Result<Resolved<FileAgent>, ResolveError>> {
    let workspace;
    let roots = if !target.is_project()
        && (roots.project.is_some() || roots.unavailable_project.is_some())
    {
        workspace = LibraryRoots {
            project: None,
            unavailable_project: None,
            ..roots.clone()
        };
        &workspace
    } else {
        roots
    };
    match roots.resolve(
        LibraryKind::Agent,
        &LibraryRef::Bare(id.into()),
        |dir, name, origin| {
            if omitted == Some(origin) {
                None
            } else {
                load_agent_in(dir, name, origin)
            }
        },
    ) {
        Err(
            ResolveError::NotFound { .. }
            | ResolveError::Untrusted { .. }
            | ResolveError::Collision { .. },
        ) => None,
        resolved => Some(resolved),
    }
}

fn locate_for_write(
    roots: &LibraryRoots,
    target: &Origin,
    id: &str,
    omitted: Option<&Origin>,
) -> Result<Option<(Origin, PathBuf)>, String> {
    resolve_for_write(roots, target, id, omitted).map_or(Ok(None), |resolved| {
        library::located(resolved, |agent| agent.file_path)
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentFenceWidening {
    pub id: String,
    pub layer: Origin,
    pub previous: StatedReach,
    pub next: StatedReach,
    pub uncovers: Option<Origin>,
}

fn previous_setting<T: Default>(
    replaced: Option<T>,
    in_force: Option<Option<T>>,
    widens: impl Fn(&T, &T) -> bool,
    narrowest: T,
) -> Option<T> {
    match (replaced, in_force) {
        (Some(replaced), Some(active))
            if widens(&replaced, active.as_ref().unwrap_or(&narrowest)) =>
        {
            active
        }
        (Some(replaced), _) => Some(replaced),
        (None, Some(active)) => active,
        (None, None) => Some(T::default()),
    }
}

impl AgentFenceWidening {
    fn by_saving(
        id: &str,
        layer: &Origin,
        replaced: Option<AgentReach>,
        in_force: Option<(Origin, PathBuf)>,
        next: AgentReach,
    ) -> Option<Self> {
        let in_force = in_force.map(|(_, path)| reach_in_file(&path));
        let previous = StatedReach {
            fence: previous_setting(
                replaced.as_ref().map(|reach| reach.fence),
                in_force.as_ref().map(|reach| reach.fence),
                |next, previous| next.widens(*previous),
                AgentReach::NARROWEST.fence,
            ),
            network: previous_setting(
                replaced.as_ref().map(|reach| reach.network),
                in_force.as_ref().map(|reach| reach.network),
                |next, previous| next.widens(*previous),
                AgentReach::NARROWEST.network,
            ),
            mcp_servers: previous_setting(
                replaced.map(|reach| reach.mcp_servers),
                in_force.map(|reach| reach.mcp_servers),
                McpReach::widens,
                AgentReach::NARROWEST.mcp_servers,
            ),
        };
        next.widens(&previous.at_narrowest())
            .then(|| AgentFenceWidening {
                id: id.to_owned(),
                layer: layer.clone(),
                previous,
                next: StatedReach {
                    fence: Some(next.fence),
                    network: Some(next.network),
                    mcp_servers: Some(next.mcp_servers),
                },
                uncovers: None,
            })
    }

    fn by_uncovering(
        id: &str,
        layer: &Origin,
        deleted: StatedReach,
        (beneath, path): (Origin, PathBuf),
    ) -> Option<Self> {
        let next = reach_in_file(&path);
        next.at_widest()
            .widens(&deleted.at_narrowest())
            .then(|| AgentFenceWidening {
                id: id.to_owned(),
                layer: layer.clone(),
                previous: deleted,
                next,
                uncovers: Some(beneath),
            })
    }

    fn refusal(&self) -> String {
        let names_mcp = self
            .next
            .at_widest()
            .mcp_servers
            .widens(&self.previous.at_narrowest().mcp_servers);
        let stated = |reach: &StatedReach, unread: AgentReach| {
            let setting = |name: &str, label: Option<&str>, counts_as: &str| match label {
                Some(label) => format!("{name} `{label}`"),
                None => format!("a {name} that can't be read, which counts as `{counts_as}`"),
            };
            let mcp = match &reach.mcp_servers {
                _ if !names_mcp => String::new(),
                Some(reach) => format!(", and reaches {}", reach.label()),
                None => format!(
                    ", and has a list of MCP servers that can't be read, which counts as {}",
                    unread.mcp_servers.label()
                ),
            };
            format!(
                "{} and {}{mcp}",
                setting("fence", reach.fence.map(Fence::label), unread.fence.label()),
                setting(
                    "network",
                    reach.network.map(AgentNetwork::label),
                    unread.network.label()
                ),
            )
        };
        let previous = stated(&self.previous, AgentReach::NARROWEST);
        let next = stated(&self.next, AgentReach::WIDEST);
        let Some(beneath) = &self.uncovers else {
            return format!(
                "{} The definition of agent `{}` now in force has {previous}, and this one would have {next}, so nothing was saved.",
                Fence::WIDENING_REFUSAL,
                self.id,
            );
        };
        format!(
            "{} Agent `{}` in {} has {previous}, and the definition beneath it in {} has {next}, so nothing was deleted. Ask the operator, with a cairn:~/questions append, to delete it in the Library.",
            Fence::WIDENING_RULE,
            self.id,
            self.layer.place(),
            beneath.place(),
        )
    }
}

fn reach_in_file(path: &Path) -> StatedReach {
    std::fs::read(path).map_or(StatedReach::UNREADABLE, |content| stated_reach(&content))
}

pub enum AgentFenceGate<'a> {
    Unverified,
    Verified(&'a AgentFenceWidening),
    Inspect(&'a OnceLock<Option<AgentFenceWidening>>),
}

impl AgentFenceGate<'_> {
    fn check(self, widening: Option<AgentFenceWidening>) -> Result<(), String> {
        match (self, widening) {
            (Self::Inspect(out), widening) => {
                out.set(widening)
                    .map_err(|_| "Agent fence inspection already finished")?;
                Err(FENCE_INSPECTION_COMPLETE.into())
            }
            (Self::Unverified, None) => Ok(()),
            (Self::Verified(expected), Some(actual)) if *expected == actual => Ok(()),
            (Self::Verified(_), _) => {
                Err("The agent's fence changed; review the edit and verify it again".into())
            }
            (Self::Unverified, Some(widening)) => Err(widening.refusal()),
        }
    }
}

pub const FENCE_INSPECTION_COMPLETE: &str = "Agent fence inspection complete";

pub fn save_agent(
    roots: &LibraryRoots,
    agent: &FileAgent,
    layer: Option<&Origin>,
    gate: AgentFenceGate<'_>,
) -> Result<PathBuf, String> {
    // WHY: read and save share one lock so a stale edit cannot restore a wider
    // fence after another save narrowed it.
    let _guard = agent_pins::LIBRARY_PIN_WRITES
        .lock()
        .map_err(|_| "Agent write lock was poisoned")?;
    let target = layer.unwrap_or(&agent.origin);
    validate_agent_id(&agent.id, target)?;
    validate_system_flag(agent.system, target)?;
    let mut pins = agent_pins::load_pins(&roots.workspace);

    if let Origin::Pack { id: pack } = target {
        let shipped = pack_version(roots, pack, &agent.id)?;
        let (file_agent, pin) = split_pins(agent, &shipped);
        if !same_definition(&file_agent, &shipped) {
            return Err(library::pack_edit_refusal(
                LibraryKind::Agent,
                &agent.id,
                pack,
            ));
        }
        gate.check(None)?;
        if pins.get(&agent.id).cloned().unwrap_or_default() != pin {
            pins.set(&agent.id, pin);
        }
        return agent_pins::save_pins(&roots.workspace, &pins);
    }

    let path = if layer.is_none() && !agent.file_path.as_os_str().is_empty() {
        agent.file_path.clone()
    } else {
        roots
            .layer_dir(LibraryKind::Agent, target)
            .ok_or("Project path required for project-scoped agent")?
            .join(format!("{}.md", agent.id))
    };
    let previous = if path.is_file() {
        match load_agent_file(&path, target.clone()) {
            ConfigResult::Ok(file) => Some(file.reach()),
            ConfigResult::Err { error, .. } => return Err(error),
        }
    } else {
        None
    };
    let in_force = locate_for_write(roots, target, &agent.id, None)?;
    gate.check(AgentFenceWidening::by_saving(
        &agent.id,
        target,
        previous,
        in_force,
        agent.reach(),
    ))?;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)
            .map_err(|e| format!("Failed to create agents directory: {e}"))?;
    }

    if let Origin::Pack { id: pack } = &agent.origin {
        let shipped = pack_version(roots, pack, &agent.id)?;
        let (mut file_agent, pin) = split_pins(agent, &shipped);
        file_agent.origin = target.clone();
        write_agent_file(&path, &file_agent)?;
        if pins.get(&agent.id).cloned().unwrap_or_default() != pin {
            pins.set(&agent.id, pin);
            agent_pins::save_pins(&roots.workspace, &pins)?;
        }
        return Ok(path);
    }

    write_agent_file(&path, agent)?;
    if pins.get(&agent.id).is_some() {
        pins.set(&agent.id, AgentPin::default());
        agent_pins::save_pins(&roots.workspace, &pins)?;
    }
    Ok(path)
}

pub fn agent_stage_paths(roots: &LibraryRoots, primary_path: &Path) -> Vec<PathBuf> {
    let mut paths = vec![primary_path.to_path_buf()];
    let pins = agent_pins::pins_path(&roots.workspace);
    // WHY: staging an absent, untracked path fails the whole commit.
    if pins.exists() && pins != primary_path {
        paths.push(pins);
    }
    paths
}

fn split_pins(desired: &FileAgent, on_disk: &FileAgent) -> (FileAgent, AgentPin) {
    fn pin<T: Clone + PartialEq>(
        desired: &Option<T>,
        file: &Option<T>,
        file_slot: &mut Option<T>,
    ) -> Option<T> {
        match (desired, file) {
            (desired, file) if desired == file => None,
            (None, Some(_)) => {
                *file_slot = None;
                None
            }
            (Some(value), _) => Some(value.clone()),
            (None, None) => None,
        }
    }

    let allotment = |agent: &FileAgent| (!agent.models.is_empty()).then(|| agent.models.clone());

    let mut file_agent = desired.clone();
    file_agent.icon = on_disk.icon.clone();
    file_agent.models = on_disk.models.clone();
    let file_models = allotment(on_disk);
    let mut models_slot = file_models.clone();

    let pin = AgentPin {
        icon: pin(&desired.icon, &on_disk.icon, &mut file_agent.icon),
        models: pin(&allotment(desired), &file_models, &mut models_slot),
        ..AgentPin::default()
    };
    if models_slot.is_none() {
        file_agent.models.clear();
    }
    (file_agent, pin)
}

fn same_definition(a: &FileAgent, b: &FileAgent) -> bool {
    a.name == b.name
        && a.description.trim() == b.description.trim()
        && a.prompt.trim() == b.prompt.trim()
        && a.models == b.models
        && a.reach() == b.reach()
        && a.skills == b.skills
        && a.hooks == b.hooks
        && a.icon == b.icon
        && a.bundles == b.bundles
        && a.seed_budget_tokens == b.seed_budget_tokens
        && a.seed_eras == b.seed_eras
        && a.read_only == b.read_only
        && a.system == b.system
}

fn write_agent_file(path: &Path, agent: &FileAgent) -> Result<(), String> {
    let markdown = agent_to_markdown(AgentExportData {
        id: &agent.id,
        name: &agent.name,
        description: &agent.description,
        models: &agent.models,
        prompt: &agent.prompt,
        fence: agent.fence,
        network: agent.network,
        allowed_mcp_servers: agent.allowed_mcp_servers.as_deref(),
        skills: agent.skills.as_deref(),
        hooks: agent.hooks.as_ref(),
        icon: agent.icon.as_deref(),
        bundles: &agent.bundles,
        seed_budget_tokens: agent.seed_budget_tokens,
        seed_eras: agent.seed_eras,
        read_only: agent.read_only,
    });

    std::fs::write(path, markdown).map_err(|e| format!("Failed to write agent file: {}", e))
}

pub fn delete_agent(
    roots: &LibraryRoots,
    id: &str,
    layer: Option<&Origin>,
    gate: AgentFenceGate<'_>,
) -> Result<Option<PathBuf>, String> {
    let _guard = agent_pins::LIBRARY_PIN_WRITES
        .lock()
        .map_err(|_| "Agent write lock was poisoned")?;
    let (origin, path) = match layer {
        Some(origin @ (Origin::Project { .. } | Origin::Workspace)) => {
            let Some(dir) = roots.layer_dir(LibraryKind::Agent, origin) else {
                return Err(format!("No {origin} layer to delete agent `{id}` from"));
            };
            let Some(path) = library::matching_definition(&dir, id, |path| {
                library::file_definition(path, "md")
            })?
            else {
                return Ok(None);
            };
            (origin.clone(), path)
        }
        _ => {
            let resolved = match layer {
                Some(pack) => find_agent_in(roots, pack, id),
                None => resolve_agent(roots, id),
            };
            match library::located(resolved, |agent| agent.file_path)? {
                Some(located) => located,
                None => return Ok(None),
            }
        }
    };
    let canonical = id_from_path(&path).unwrap_or_else(|| id.to_owned());
    if validate_agent_id(&canonical, &origin).is_err() {
        gate.check(None)?;
        return library::remove_definition(roots, LibraryKind::Agent, &canonical, &origin, &path)
            .map(Some);
    }
    let mut widening = None;
    if let Some(beneath) = locate_for_write(roots, &origin, id, Some(&origin))? {
        let active = locate_for_write(roots, &origin, id, None)?;
        if active.is_none_or(|(active, _)| active != beneath.0) {
            widening =
                AgentFenceWidening::by_uncovering(id, &origin, reach_in_file(&path), beneath);
        }
    }
    gate.check(widening)?;
    let id = canonical.as_str();
    let changed = library::remove_definition(roots, LibraryKind::Agent, id, &origin, &path)?;
    let mut pins = agent_pins::load_pins(&roots.workspace);
    if pins.get(id).is_some() {
        pins.set(id, AgentPin::default());
        agent_pins::save_pins(&roots.workspace, &pins)?;
    }
    Ok(Some(changed))
}

pub fn refuse_saving_a_wider_fence(
    beneath: Option<&LibraryRoots>,
    layer: &Origin,
    id: &str,
    replaced: Option<AgentReach>,
    next: AgentReach,
) -> Result<(), String> {
    let covered = match beneath {
        Some(roots) => locate_for_write(roots, &Origin::Workspace, id, None)?,
        None => None,
    };
    AgentFenceGate::Unverified.check(AgentFenceWidening::by_saving(
        id, layer, replaced, covered, next,
    ))
}

pub fn refuse_uncovering_a_wider_fence(
    beneath: &LibraryRoots,
    layer: &Origin,
    id: &str,
    deleted: &[u8],
) -> Result<(), String> {
    let widening = locate_for_write(beneath, &Origin::Workspace, id, None)?.and_then(|beneath| {
        AgentFenceWidening::by_uncovering(id, layer, stated_reach(deleted), beneath)
    });
    AgentFenceGate::Unverified.check(widening)
}

fn load_agent_file(path: &Path, origin: Origin) -> ConfigResult<FileAgent> {
    let id = match id_from_path(path) {
        Some(id) => id,
        None => {
            return ConfigResult::Err {
                path: path.to_path_buf(),
                error: "Could not determine agent ID from filename".to_string(),
            }
        }
    };

    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) => {
            return ConfigResult::Err {
                path: path.to_path_buf(),
                error: format!("Failed to read file: {}", e),
            }
        }
    };

    match parse_agent_markdown_in(&content, Some(&id), &origin) {
        Ok(parsed) => ConfigResult::Ok(FileAgent {
            id,
            name: parsed.name,
            description: parsed.description,
            prompt: parsed.prompt,
            models: parsed.models,
            fence: parsed.fence,
            network: parsed.network,
            allowed_mcp_servers: parsed.allowed_mcp_servers,
            skills: parsed.skills,
            hooks: parsed.hooks,
            icon: parsed.icon,
            bundles: parsed.bundles,
            seed_budget_tokens: parsed.seed_budget_tokens,
            seed_eras: parsed.seed_eras,
            read_only: parsed.read_only,
            system: parsed.system,
            origin,
            file_path: path.to_path_buf(),
        }),
        Err(e) => ConfigResult::Err {
            path: path.to_path_buf(),
            error: cairn_sandbox::read_guard::ReadGuard::for_this_machine().error_about(path, e),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::test_support::*;
    use tempfile::tempdir;

    fn agent_body(name: &str) -> String {
        format!("---\nname: {name}\ndescription: d\n---\n\n{name} prompt.")
    }

    #[test]
    fn get_agent_walks_project_then_workspace() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let project_dir = temp.path().join("project");
        std::fs::create_dir_all(&config_dir).unwrap();
        write_item(
            &config_dir,
            LibraryKind::Agent,
            "Shared",
            &agent_body("Workspace"),
        );
        write_item(
            &project_root(&project_dir),
            LibraryKind::Agent,
            "shared",
            &agent_body("Project"),
        );
        write_item(
            &config_dir,
            LibraryKind::Agent,
            "workspace-only",
            &agent_body("Workspace Only"),
        );
        let roots = LibraryRoots::workspace(&config_dir).with_project(project(
            &project_dir,
            "demo",
            crate::library::ProjectTrust::Trusted,
        ));

        for spelling in ["shared", "Shared"] {
            let shared = resolve_agent(&roots, spelling).unwrap();
            assert_eq!(shared.item.id, "shared");
            assert_eq!(shared.item.name, "Project");
            assert_eq!(shared.shadows, [Origin::Workspace]);
        }
        let rows = list_agent_rows(&roots).unwrap();
        let shared: Vec<_> = rows
            .iter()
            .filter(|row| row.name.eq_ignore_ascii_case("shared"))
            .collect();
        assert_eq!(shared.len(), 1);
        assert_eq!(shared[0].name, "shared");
        assert_eq!(shared[0].shadows, [Origin::Workspace]);

        let workspace = get_agent(&roots, "workspace-only").unwrap().unwrap();
        assert_eq!(workspace.name, "Workspace Only");
        assert_eq!(workspace.origin, Origin::Workspace);

        assert!(get_agent(&roots, "missing").unwrap().is_none());
    }

    #[test]
    fn a_workspace_agent_keeps_its_pins_in_the_file() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        write_item(config_dir, LibraryKind::Agent, "mine", &agent_body("Mine"));
        let mut stale = agent_pins::AgentPins::default();
        stale.set(
            "mine",
            AgentPin {
                icon: Some("old".into()),
                ..Default::default()
            },
        );
        agent_pins::save_pins(config_dir, &stale).unwrap();
        let roots = LibraryRoots::workspace(config_dir);

        let mut agent = get_agent(&roots, "mine").unwrap().unwrap();
        assert_eq!(
            agent.icon.as_deref(),
            Some("old"),
            "the loader applies pins"
        );
        agent.models = vec![AllotmentEntry::Pool("lg".into())];
        agent.icon = None;
        save_agent(&roots, &agent, None, AgentFenceGate::Unverified).unwrap();

        let text = std::fs::read_to_string(config_dir.join("agents/mine.md")).unwrap();
        assert_eq!(
            crate::agent_markdown::parse_agent_markdown(&text)
                .unwrap()
                .models,
            vec![AllotmentEntry::Pool("lg".into())],
            "{text}"
        );
        assert!(agent_pins::load_pins(config_dir).get("mine").is_none());
        let reloaded = get_agent(&roots, "mine").unwrap().unwrap();
        assert_eq!(reloaded.icon, None);
    }

    #[test]
    fn orphaned_queue_fix_pin_does_not_hide_other_pins_or_reserve_the_name() {
        let temp = tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let project_dir = temp.path().join("project");
        let definitions = project_root(&project_dir);
        let roots = LibraryRoots::workspace(&workspace).with_project(project(
            &project_dir,
            "demo",
            crate::library::ProjectTrust::Trusted,
        ));
        write_item(
            &workspace,
            LibraryKind::Agent,
            "other",
            &agent_body("Other"),
        );
        std::fs::write(
            agent_pins::pins_path(&workspace),
            "agents:\n  queue-fix: {icon: wrench, tier: lg}\n  other: {icon: beaker}\n",
        )
        .unwrap();

        assert_eq!(
            resolve_delegate_launch(&roots, "queue-fix").unwrap_err(),
            "Agent config not found: queue-fix"
        );
        assert_eq!(
            resolve_agent(&roots, "other").unwrap().item.icon.as_deref(),
            Some("beaker")
        );
        assert!(!list_agents(&roots)
            .unwrap()
            .iter()
            .any(|row| matches!(row, ConfigResult::Ok(agent) if agent.id == "queue-fix")));

        for dir in [&workspace, &definitions] {
            let path = write_item(
                dir,
                LibraryKind::Agent,
                "queue-fix",
                &agent_body("Custom repair"),
            );
            let mut agent = resolve_delegate_launch(&roots, "queue-fix").unwrap().agent;
            assert_eq!(
                agent.classification(),
                cairn_domain::AgentClassification::Custom
            );
            if dir == &workspace {
                assert_eq!(agent.icon.as_deref(), Some("wrench"));
                assert_eq!(agent.models, vec![AllotmentEntry::Pool("lg".into())]);
            }
            agent.prompt = "Edited custom repair prompt.".into();
            assert_eq!(
                save_agent(&roots, &agent, None, AgentFenceGate::Unverified).unwrap(),
                path
            );
            assert!(list_agents(&roots)
                .unwrap()
                .iter()
                .any(|row| matches!(row, ConfigResult::Ok(agent)
                    if agent.id == "queue-fix" && agent.prompt == "Edited custom repair prompt.")));
        }
    }

    #[test]
    fn reserved_agent_overrides_can_be_deleted_without_removing_core_pins() {
        let temp = tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let project_dir = temp.path().join("project");
        install_pack_lock(&workspace, "core", &[]);
        let roots = LibraryRoots::workspace(&workspace).with_project(project(
            &project_dir,
            "demo",
            crate::library::ProjectTrust::Trusted,
        ));
        let core = Origin::Pack { id: "core".into() };
        let definitions = project_root(&project_dir);
        let project = Origin::Project { key: "demo".into() };
        let mut pins = agent_pins::AgentPins::default();
        for (id, dir, layer) in [
            ("inference-profiler", &workspace, None),
            ("inference-profiler", &definitions, Some(&project)),
        ] {
            write_item(
                &pack_root(&workspace, "core"),
                LibraryKind::Agent,
                id,
                &agent_body(id),
            );
            let leftover = write_item(dir, LibraryKind::Agent, id, &agent_body("Leftover"));
            pins.set(
                id,
                AgentPin {
                    icon: Some("pinned".into()),
                    ..Default::default()
                },
            );
            agent_pins::save_pins(&workspace, &pins).unwrap();

            assert!(matches!(
                resolve_agent(&roots, id),
                Err(ResolveError::Broken { .. })
            ));
            let observed = OnceLock::new();
            let preview = delete_agent(&roots, id, layer, AgentFenceGate::Inspect(&observed));
            assert_eq!(preview.unwrap_err(), FENCE_INSPECTION_COMPLETE);
            assert!(observed.get().is_some_and(Option::is_none));
            assert!(leftover.exists());

            assert_eq!(
                delete_agent(&roots, id, layer, AgentFenceGate::Unverified).unwrap(),
                Some(leftover.clone())
            );
            assert!(!leftover.exists());
            let resolved = resolve_agent(&roots, id).unwrap();
            assert_eq!(resolved.origin, core);
            assert_eq!(resolved.item.icon.as_deref(), Some("pinned"));
        }
    }

    #[test]
    fn deleting_an_override_rechecks_the_fallback_after_verification() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        install_pack_lock(config_dir, "core", &[]);
        let shipped = write_item(
            &pack_root(config_dir, "core"),
            LibraryKind::Agent,
            "audit",
            &agent_body("Pack audit"),
        );
        let personal = write_item(
            config_dir,
            LibraryKind::Agent,
            "audit",
            &agent_body("Personal audit").replace("description: d", "description: d\nfence: deny"),
        );
        let roots = LibraryRoots::workspace(config_dir);
        let observed = OnceLock::new();
        let refusal = delete_agent(&roots, "audit", None, AgentFenceGate::Inspect(&observed));
        assert_eq!(refusal.unwrap_err(), FENCE_INSPECTION_COMPLETE);
        assert!(personal.exists(), "preview never removes the override");
        let approved = observed.get().unwrap().as_ref().unwrap();
        assert_eq!(
            (approved.previous.fence, approved.next.fence),
            (Some(Fence::Deny), Some(Fence::Ask))
        );

        std::fs::write(
            shipped,
            agent_body("Pack audit").replace("description: d", "description: d\nfence: allow"),
        )
        .unwrap();
        let stale = delete_agent(&roots, "audit", None, AgentFenceGate::Verified(approved));
        assert!(stale.unwrap_err().contains("fence changed"));
        assert!(
            personal.exists(),
            "the earlier proof cannot expose a wider fallback"
        );

        std::fs::write(&personal, "---\nname: [\nfence: ask\n---\n").unwrap();
        let observed = OnceLock::new();
        delete_agent(&roots, "audit", None, AgentFenceGate::Inspect(&observed)).unwrap_err();
        let unreadable = observed.get().unwrap().as_ref().unwrap();
        assert_eq!(
            (unreadable.previous.fence, unreadable.next.fence),
            (None, Some(Fence::Allow))
        );
        delete_agent(&roots, "audit", None, AgentFenceGate::Verified(unreadable)).unwrap();
        assert!(!personal.exists());
    }

    #[test]
    fn saving_over_a_definition_that_does_not_parse_is_judged_by_its_fence() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        install_pack_lock(config_dir, "core", &[]);
        let roots = LibraryRoots::workspace(config_dir);
        let path = config_dir.join("agents/audit.md");
        let agent = |fence| {
            let body = agent_body("Audit");
            let parsed = write_item(config_dir, LibraryKind::Agent, "audit", &body);
            let ConfigResult::Ok(mut agent) = load_agent_file(&parsed, Origin::Workspace) else {
                panic!("the fixture parses");
            };
            std::fs::remove_file(parsed).unwrap();
            agent.fence = fence;
            agent
        };
        let retired = |fence: &str| format!("---\nname: Old\ntier: lg\n{fence}---\n\np");
        let unreadable = "---\nname: [Old\nfence: ask\n---\n\np".to_string();
        let (deny, ask, allow) = (Some(Fence::Deny), Some(Fence::Ask), Some(Fence::Allow));
        for (beneath, next, saves) in [
            (retired(""), ask, true),
            (retired(""), None, true),
            (retired(""), allow, false),
            (retired("fence: deny\n"), None, false),
            (retired("fence: allow\n"), allow, true),
            (unreadable.clone(), ask, false),
            (unreadable.clone(), deny, true),
        ] {
            write_pack_item(config_dir, "core", LibraryKind::Agent, "audit", &beneath);
            let agent = agent(next);
            let saved = save_agent(&roots, &agent, None, AgentFenceGate::Unverified);
            assert_eq!(saved.is_ok(), saves, "{beneath} {next:?}: {saved:?}");
            assert_eq!(path.exists(), saves);
            if let Err(error) = saved {
                assert!(Fence::is_widening_refusal(&error), "{error}");
            }
        }

        let agent = agent(ask);
        let observed = OnceLock::new();
        save_agent(&roots, &agent, None, AgentFenceGate::Inspect(&observed)).unwrap_err();
        let widening = observed.get().unwrap().as_ref().unwrap();
        assert_eq!((widening.previous.fence, widening.next.fence), (None, ask));
        save_agent(&roots, &agent, None, AgentFenceGate::Verified(widening)).unwrap();
        assert!(path.exists());

        std::fs::write(&path, &unreadable).unwrap();
        let mut narrower = agent.clone();
        narrower.fence = deny;
        save_agent(&roots, &narrower, None, AgentFenceGate::Unverified).unwrap_err();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), unreadable);
    }

    #[test]
    fn a_network_is_widened_only_by_the_operator_whatever_the_fence_does() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        install_pack_lock(config_dir, "core", &[]);
        let roots = LibraryRoots::workspace(config_dir);
        let body = |keys: &str| {
            agent_body("Audit").replace("description: d", &format!("description: d\n{keys}"))
        };
        let confined = body("fence: ask\nnetwork: relayOnly");
        let path = write_item(config_dir, LibraryKind::Agent, "audit", &confined);
        let agent = |fence, network| {
            let mut agent = get_agent(&roots, "audit").unwrap().unwrap();
            assert_eq!(agent.network, Some(AgentNetwork::RelayOnly));
            agent.fence = Some(fence);
            agent.network = network;
            agent
        };
        for network in [None, Some(AgentNetwork::Ambient)] {
            for fence in [Fence::Deny, Fence::Ask] {
                let error = save_agent(
                    &roots,
                    &agent(fence, network),
                    None,
                    AgentFenceGate::Unverified,
                )
                .unwrap_err();
                assert!(Fence::is_widening_refusal(&error), "{error}");
                assert!(error.contains("network `relayOnly`"), "{error}");
                assert_eq!(std::fs::read_to_string(&path).unwrap(), confined);
            }
        }

        write_pack_item(
            config_dir,
            "core",
            LibraryKind::Agent,
            "audit",
            &body("fence: deny"),
        );
        let error = delete_agent(&roots, "audit", None, AgentFenceGate::Unverified).unwrap_err();
        assert!(Fence::is_widening_refusal(&error), "{error}");
        assert!(path.exists());

        let wider = agent(Fence::Ask, Some(AgentNetwork::Ambient));
        let observed = OnceLock::new();
        save_agent(&roots, &wider, None, AgentFenceGate::Inspect(&observed)).unwrap_err();
        let widening = observed.get().unwrap().as_ref().unwrap();
        assert_eq!(
            (widening.previous.network, widening.next.network),
            (Some(AgentNetwork::RelayOnly), Some(AgentNetwork::Ambient))
        );
        save_agent(&roots, &wider, None, AgentFenceGate::Verified(widening)).unwrap();
        assert_eq!(
            get_agent(&roots, "audit").unwrap().unwrap().network,
            Some(AgentNetwork::Ambient)
        );

        std::fs::write(&path, "---\nname: [A\nnetwork: ambient\n---\n\np").unwrap();
        let error = delete_agent(&roots, "audit", None, AgentFenceGate::Unverified).unwrap_err();
        assert!(error.contains("a network that can't be read"), "{error}");
    }

    #[test]
    fn an_mcp_list_is_widened_only_by_the_operator() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        install_pack_lock(config_dir, "core", &[]);
        let roots = LibraryRoots::workspace(config_dir);
        let body = |keys: &str| {
            agent_body("Audit").replace("description: d", &format!("description: d\n{keys}"))
        };
        let listed = body("allowedMcpServers: [bugs, wiki]");
        let path = write_item(config_dir, LibraryKind::Agent, "audit", &listed);
        let agent = |allowed: Option<&[&str]>| {
            let mut agent = get_agent(&roots, "audit").unwrap().unwrap();
            agent.allowed_mcp_servers =
                allowed.map(|names| names.iter().map(ToString::to_string).collect());
            agent
        };
        let save = |allowed| save_agent(&roots, &agent(allowed), None, AgentFenceGate::Unverified);
        for wider in [
            None,
            Some(&["other"][..]),
            Some(&["bugs", "wiki", "other"][..]),
        ] {
            let error = save(wider).unwrap_err();
            assert!(Fence::is_widening_refusal(&error), "{error}");
            assert!(
                error.contains("only the MCP servers `bugs`, `wiki`"),
                "{error}"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), listed);
        }
        save(Some(&["bugs"])).unwrap();
        save(Some(&[])).unwrap();
        save(Some(&["bugs"])).unwrap_err();

        write_pack_item(config_dir, "core", LibraryKind::Agent, "audit", &body(""));
        let error = delete_agent(&roots, "audit", None, AgentFenceGate::Unverified).unwrap_err();
        assert!(error.contains("every MCP server"), "{error}");

        let observed = OnceLock::new();
        let wider = agent(None);
        save_agent(&roots, &wider, None, AgentFenceGate::Inspect(&observed)).unwrap_err();
        let widening = observed.get().unwrap().as_ref().unwrap();
        save_agent(&roots, &wider, None, AgentFenceGate::Verified(widening)).unwrap();
        assert_eq!(
            get_agent(&roots, "audit")
                .unwrap()
                .unwrap()
                .reach()
                .mcp_servers,
            McpReach::Every
        );

        std::fs::write(&path, body("allowedMcpServers: bugs")).unwrap();
        let error = delete_agent(&roots, "audit", None, AgentFenceGate::Unverified).unwrap_err();
        assert!(
            error.contains("a list of MCP servers that can't be read"),
            "{error}"
        );
    }

    #[test]
    fn a_workspace_reference_answers_only_from_the_workspace() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let project = temp.path().join("project");
        std::fs::create_dir_all(project.join(".cairn")).unwrap();
        install_pack_lock(&config_dir, "core", &[]);
        write_pack_item(
            &config_dir,
            "core",
            LibraryKind::Agent,
            "audit",
            &agent_body("Pack"),
        );
        write_item(
            &project.join(".cairn"),
            LibraryKind::Agent,
            "audit",
            &agent_body("Project"),
        );
        let roots = crate::library::test_support::trusted_roots(&config_dir, &project);
        assert_eq!(get_agent(&roots, "audit").unwrap().unwrap().name, "Project");
        assert!(get_agent(&roots, "workspace:audit").unwrap().is_none());
        assert!(resolve_launch_agent(&roots, "workspace:audit").is_err());

        let own = write_item(
            &config_dir,
            LibraryKind::Agent,
            "audit",
            &agent_body("Workspace"),
        );
        let found = resolve_agent(&roots, "workspace:audit").unwrap();
        assert_eq!(
            (found.item.name.as_str(), found.origin),
            ("Workspace", Origin::Workspace)
        );

        let keyed = |name: &str, servers: &str| {
            agent_body(name).replace(
                "description: d",
                &format!("description: d\nnetwork: relayOnly\nallowedMcpServers: {servers}"),
            )
        };
        std::fs::write(&own, keyed("Workspace", "[bugs]")).unwrap();
        write_item(
            &project.join(".cairn"),
            LibraryKind::Agent,
            "audit",
            &keyed("Project", "[bugs, wiki]"),
        );
        for (reference, reaches_wiki) in [("audit", true), ("workspace:audit", false)] {
            let reach = resolve_agent(&roots, reference).unwrap().item.reach();
            assert_eq!(
                ["bugs", "wiki"].map(|name| reach.mcp_servers.admits(name)),
                [true, reaches_wiki],
                "a merged project definition never widens the workspace copy: {reference}"
            );
        }

        std::fs::write(&own, "no frontmatter").unwrap();
        assert!(get_agent(&roots, "workspace:audit").is_err());
        assert!(resolve_agent(&roots, "workspace:").is_err());
    }

    #[test]
    fn mixed_case_pack_references_remain_removed() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        install_pack_lock(config_dir, "core", &[]);
        write_pack_item(
            config_dir,
            "core",
            LibraryKind::Agent,
            "explore",
            &agent_body("Explore"),
        );
        let roots = LibraryRoots::workspace(config_dir);
        let pack = Origin::Pack { id: "core".into() };
        assert_eq!(resolve_agent(&roots, "Explore").unwrap().item.id, "explore");
        delete_agent(&roots, "Explore", Some(&pack), AgentFenceGate::Unverified)
            .unwrap()
            .unwrap();
        let roots = LibraryRoots::workspace(config_dir);
        assert!(get_agent(&roots, "Explore").unwrap().is_none());
        assert!(
            matches!(resolve_agent(&roots, "cairn://packs/core/agents/Explore"), Err(ResolveError::Removed { name, .. }) if name == "explore")
        );
        assert!(matches!(
            find_agent_in(&roots, &pack, "Explore"),
            Err(ResolveError::Removed { .. })
        ));
    }

    #[test]
    fn a_malformed_pack_agent_can_be_removed_from_its_pack() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        install_pack_lock(config_dir, "core", &[]);
        let shipped = write_pack_item(
            config_dir,
            "core",
            LibraryKind::Agent,
            "broken",
            "no frontmatter",
        );

        let core = Origin::Pack { id: "core".into() };
        let roots = LibraryRoots::workspace(config_dir);
        assert!(matches!(
            resolve_agent(&roots, "broken"),
            Err(ResolveError::Broken { .. })
        ));

        let changed = delete_agent(&roots, "broken", Some(&core), AgentFenceGate::Unverified)
            .unwrap()
            .unwrap();
        assert_eq!(changed, crate::pack::lock::lock_path(config_dir, "core"));
        assert_eq!(std::fs::read_to_string(shipped).unwrap(), "no frontmatter");
        assert!(
            resolve_agent(&LibraryRoots::workspace(config_dir), "broken")
                .unwrap_err()
                .is_not_found()
        );
    }

    #[test]
    fn removing_a_pack_agent_cannot_expose_a_wider_fallback() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        for (pack, fence) in [("narrow", "deny"), ("wide", "allow")] {
            install_pack_lock(config_dir, pack, &[]);
            write_pack_item(
                config_dir,
                pack,
                LibraryKind::Agent,
                "audit",
                &agent_body(pack)
                    .replace("description: d", &format!("description: d\nfence: {fence}")),
            );
        }
        let roots = LibraryRoots::workspace(config_dir);
        let remove = |pack: &str| {
            let origin = Origin::Pack { id: pack.into() };
            delete_agent(&roots, "audit", Some(&origin), AgentFenceGate::Unverified)
        };

        assert!(Fence::is_widening_refusal(&remove("narrow").unwrap_err()));
        assert!(crate::pack::lock::read_lock(config_dir, "narrow")
            .unwrap()
            .removed
            .is_empty());

        remove("wide").unwrap().unwrap();
        assert_eq!(
            resolve_agent(&LibraryRoots::workspace(config_dir), "audit")
                .unwrap()
                .origin,
            Origin::Pack {
                id: "narrow".into()
            }
        );
    }

    #[test]
    fn a_pack_agent_is_pinned_or_shadowed_but_never_edited() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        install_pack_lock(config_dir, "core", &[]);
        let shipped = write_item(
            &pack_root(config_dir, "core"),
            LibraryKind::Agent,
            "build",
            &agent_body("Build"),
        );
        let before = std::fs::read(&shipped).unwrap();
        let roots = LibraryRoots::workspace(config_dir);

        let mut agent = get_agent(&roots, "build").unwrap().unwrap();
        assert_eq!(agent.origin, Origin::Pack { id: "core".into() });
        agent.icon = Some("hammer".into());
        save_agent(&roots, &agent, None, AgentFenceGate::Unverified).unwrap();
        assert_eq!(std::fs::read(&shipped).unwrap(), before);
        assert_eq!(
            get_agent(&roots, "Build").unwrap().unwrap().icon.as_deref(),
            Some("hammer")
        );

        agent.prompt = "Changed.".into();
        save_agent(&roots, &agent, None, AgentFenceGate::Unverified).unwrap_err();

        let written = save_agent(
            &roots,
            &agent,
            Some(&Origin::Workspace),
            AgentFenceGate::Unverified,
        )
        .unwrap();
        assert_eq!(written, config_dir.join("agents/build.md"));
        assert_eq!(std::fs::read(&shipped).unwrap(), before);
        let resolved = resolve_agent(&roots, "build").unwrap();
        assert_eq!(resolved.origin, Origin::Workspace);
        assert_eq!(resolved.shadows, vec![Origin::Pack { id: "core".into() }]);
        assert_eq!(resolved.item.prompt, "Changed.");
        assert_eq!(
            resolved.item.icon.as_deref(),
            Some("hammer"),
            "pins still apply"
        );

        delete_agent(&roots, "build", None, AgentFenceGate::Unverified).unwrap();
        assert!(!config_dir.join("agents/build.md").exists());
        let roots = LibraryRoots::workspace(config_dir);
        assert_eq!(
            resolve_agent(&roots, "build").unwrap().origin,
            Origin::Pack { id: "core".into() }
        );
        assert!(crate::pack::lock::read_lock(config_dir, "core")
            .unwrap()
            .removed
            .is_empty());
    }
}
