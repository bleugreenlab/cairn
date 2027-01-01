use super::*;
use crate::handle::*;
use cairn_config::fleet::FleetConfig;

pub fn set_machine_role(
    orch: &dyn ManagementHost,
    reference: &str,
    role: cairn_config::fleet::MachineRole,
) -> Result<RoleOutcome, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    mutate_fleet(orch, |config| {
        config.change_machine_role(&executor_id, role)?;
        Ok(())
    })?;
    Ok(RoleOutcome {
        name: public_name(orch, &executor_id),
        role,
    })
}

pub fn set_object_mirror(
    orch: &dyn ManagementHost,
    reference: &str,
    settings: Option<cairn_config::fleet::ObjectMirrorSettings>,
) -> Result<String, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    mutate_fleet(orch, |config| {
        if let Some(settings) = settings {
            config.object_mirrors.insert(executor_id.clone(), settings);
        } else {
            config.object_mirrors.remove(&executor_id);
        }
        config.validate()
    })?;
    orch.refresh_object_mirrors();
    let name = public_name(orch, &executor_id);
    Ok(match settings {
        Some(settings) => format!(
            "objectMirror: {name} serves the runner's Git objects to other executors \
             (store cap {} bytes, pack cache cap {} bytes)",
            settings.store_cap_bytes, settings.pack_cache_cap_bytes
        ),
        None => format!("objectMirror: {name} is no longer a mirror; its store is deleted"),
    })
}

pub fn rotate_object_grant_key(orch: &dyn ManagementHost) -> Result<(), String> {
    orch.rotate_grant_signer()?;
    orch.refresh_object_mirrors();
    Ok(())
}

pub fn set_weight_roots(
    orch: &dyn ManagementHost,
    reference: &str,
    roots: Vec<String>,
) -> Result<String, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let kept = mutate_fleet(orch, |config| {
        config.set_weight_roots(&executor_id, roots)?;
        Ok(config.weight_roots_of(&executor_id))
    })?;
    let name = public_name(orch, &executor_id);
    Ok(if kept.is_empty() {
        format!("{name} has no extra weight roots now; it looks only in its own caches")
    } else {
        format!(
            "{name} also looks for model files to reuse in {}; a root its executor's account cannot read is named on cairn://executors/{name} once it reports",
            kept.join(", ")
        )
    })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizeOverlapRequest {
    pub purpose: String,
    pub request_id: String,
    pub attempt_id: String,
    #[serde(default)]
    pub executor: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OverlapAuthorized {
    pub question: String,
    pub request_id: String,
    pub attempt_id: String,
    pub placement: String,
}

pub fn enrollment_revoked(orch: &dyn ManagementHost, executor_id: &str, device_id: &str) {
    crate::unfenced::forget(orch.config_dir(), executor_id);
    if let Some(generation) = orch.fleet().managed_generation(executor_id, device_id) {
        orch.fleet().revoke_object_link(executor_id, generation);
        orch.object_plane().note_executor_refusal(
            executor_id,
            generation,
            "its holder was removed; its commit was discarded",
        );
        orch.object_plane().revoke(executor_id, generation);
        orch.fleet().shutdown_advertised_executor(
            executor_id,
            device_id,
            generation,
            "this machine's enrollment was revoked",
        );
    }
    orch.fleet().abandon_held_executions(
        executor_id,
        "this machine's enrollment was revoked, so nothing it might still be running can report",
    );
}

pub fn purpose_debts(orch: &dyn ManagementHost) -> Vec<crate::purpose::BlockedQuestion> {
    orch.fleet().blocked_questions(None, unix_time_ms())
}

pub fn authorize_purpose_overlap(
    orch: &dyn ManagementHost,
    request: AuthorizeOverlapRequest,
    operator: &str,
) -> Result<OverlapAuthorized, String> {
    let executor_id = request.executor.as_deref().map(|reference| {
        resolve_executor_reference(orch, reference).unwrap_or_else(|_| reference.to_string())
    });
    let key = crate::purpose::PurposeKey::from_persisted(request.purpose);
    let settled = orch.fleet().authorize_purpose_overlap(
        &key,
        &(request.request_id, request.attempt_id),
        executor_id.as_deref(),
        operator,
    )?;
    Ok(OverlapAuthorized {
        question: settled.key.to_string(),
        request_id: settled.request.0.clone(),
        attempt_id: settled.request.1.clone(),
        placement: orch.fleet().purpose_debt_machine(&settled),
    })
}

pub fn set_colocated_build_root(
    orch: &dyn ManagementHost,
    reference: &str,
    path: Option<&str>,
) -> Result<BuildRootOutcome, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let name = public_name(orch, &executor_id);
    if executor_id != cairn_config::fleet::COLOCATED_EXECUTOR_ID {
        return Err(format!(
            "{name} is a remote machine. A build root moves the runner's own executor's cells (`local`); a remote keeps all of its state under the home its declaration names, so move its cairnHome instead"
        ));
    }
    let declaration = path
        .map(|path| prepare_build_root(std::path::Path::new(path), orch.config_dir()))
        .transpose()?;
    mutate_fleet(orch, |config| {
        config.colocated_build_root = declaration.clone();
        Ok(())
    })?;
    Ok(BuildRootOutcome {
        name,
        build_root: declaration.map(|declaration| declaration.path),
    })
}

#[doc(hidden)]
pub fn prepare_build_root(
    path: &std::path::Path,
    home: &std::path::Path,
) -> Result<cairn_common::executor_paths::BuildRootDeclaration, String> {
    use cairn_common::executor_paths::{
        read_build_root_marker, write_build_root_marker, BuildRootDeclaration, BUILD_ROOT_MARKER,
    };
    if !path.is_absolute() {
        return Err(format!(
            "buildRoot must be an absolute path; {} is not",
            path.display()
        ));
    }
    let metadata = std::fs::metadata(path).map_err(|error| {
        format!(
            "buildRoot {} cannot be used: {error}. Mount the volume and create the directory first; Cairn never creates a build root in place of a volume that is not there",
            path.display()
        )
    })?;
    if !metadata.is_dir() {
        return Err(format!("buildRoot {} is not a directory", path.display()));
    }
    let root = std::fs::canonicalize(path)
        .map_err(|error| format!("buildRoot {} cannot be resolved: {error}", path.display()))?;
    let home = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    if root.starts_with(&home) {
        return Err(format!(
            "buildRoot {} is inside the Cairn home {}; it must be a directory apart from it, normally on another volume. To keep cells in the home, set buildRoot to null",
            root.display(),
            home.display()
        ));
    }
    if home.starts_with(&root) {
        return Err(format!(
            "buildRoot {} contains the Cairn home {}; choose a directory beside it, not above it",
            root.display(),
            home.display()
        ));
    }
    let id = match read_build_root_marker(&root) {
        Ok(id) if !id.is_empty() => id,
        _ => {
            let id = uuid::Uuid::new_v4().to_string();
            write_build_root_marker(&root, &id).map_err(|error| {
                format!(
                    "buildRoot {} is not writable: could not write {BUILD_ROOT_MARKER}: {error}",
                    root.display()
                )
            })?;
            id
        }
    };
    Ok(BuildRootDeclaration { path: root, id })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildRootOutcome {
    pub name: String,
    pub build_root: Option<std::path::PathBuf>,
}

impl BuildRootOutcome {
    pub fn summary(&self) -> String {
        match &self.build_root {
            Some(root) => format!(
                "{} will keep its cells, managed objects, dependency catalog and build caches under {} from the next runner start; until then it uses the build root it started with. While that volume is unplugged the machine stays attached and takes no work that needs a cell, and its cells are adopted again when it returns",
                self.name,
                root.display()
            ),
            None => format!(
                "{} will keep its cells under its home again from the next runner start",
                self.name
            ),
        }
    }
}

pub fn set_host_memory_groups(
    orch: &dyn ManagementHost,
    groups: std::collections::BTreeMap<String, cairn_config::fleet::HostMemoryGroup>,
) -> Result<(), String> {
    cairn_config::settings::set_host_memory_groups(orch.config_dir(), groups, |config| {
        orch.fleet()
            .hydrate_host_memory_groups(config.host_memory_groups.clone());
    })
}

pub fn mutate_fleet<T>(
    orch: &dyn ManagementHost,
    mutate: impl FnOnce(&mut FleetConfig) -> Result<T, String>,
) -> Result<T, String> {
    cairn_config::settings::mutate_fleet(orch.config_dir(), mutate, |config| {
        orch.fleet()
            .hydrate_machine_roles(config.role_executor_ids());
        orch.fleet()
            .hydrate_publish_kinds(config.publish_kind_executor_ids());
        orch.fleet()
            .hydrate_weight_roots(config.weight_root_executor_ids());
        orch.fleet().hydrate_publisher_hosts(config);
        orch.fleet()
            .hydrate_host_memory_groups(config.host_memory_groups.clone());
        orch.fleet().hydrate_inference_routes(config);
        orch.fleet().hydrate_object_mirrors(config);
        orch.fleet().publish_drain_projection(config);
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleOutcome {
    pub name: String,
    pub role: cairn_config::fleet::MachineRole,
}

impl RoleOutcome {
    pub fn summary(&self) -> String {
        let refused = self.role.refused_classes();
        if refused.is_empty() || self.role == cairn_config::fleet::MachineRole::ExplicitOnly {
            format!(
                "{} is now {}: it {}.",
                self.name,
                self.role.label(),
                self.role.describe_accepted()
            )
        } else {
            let names: Vec<&str> = refused.iter().map(|class| class.as_str()).collect();
            let list = match names.split_last() {
                Some((last, [])) => (*last).to_string(),
                Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
                None => String::new(),
            };
            format!(
                "{} is now {}: it will not be offered {list}; work already holding a residency there may finish.",
                self.name,
                self.role.label()
            )
        }
    }
}
