use super::container::{mounts_cache, start_script, stop_script};
use super::native::{native_start_script, native_stop_script};
use super::placement::{listen_where, no_listen_address, MachineAt, Ranks};
use crate::control::Refusal;
use crate::deployment::Deployment;
use crate::inventory::ValidationError;
use crate::model::ModelFacts;
use crate::profile::{is_folder_name, Engine, InferenceProfile, Server};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rendered {
    pub start: String,
    pub stop: Option<String>,
    pub cleanup: Option<String>,
}

pub fn render(
    profile: &InferenceProfile,
    facts: Option<&ModelFacts>,
    deployment: &Deployment,
    machines: &[MachineAt],
) -> Result<Rendered, Refusal> {
    validate_weight_pins(profile)?;
    match &profile.engine {
        Engine::Command { start, stop, .. } => {
            let start = if listen_where(start, "") == *start {
                start.clone()
            } else {
                let head = machines
                    .iter()
                    .find(|machine| machine.name == deployment.head)
                    .ok_or_else(|| {
                        Refusal(format!(
                            "machine {} of deployment {} was not given to the renderer",
                            deployment.head, deployment.id
                        ))
                    })?;
                let address = head
                    .listen
                    .as_deref()
                    .ok_or_else(|| Refusal(no_listen_address(&head.name)))?;
                listen_where(start, address)
            };
            Ok(Rendered {
                start,
                stop: stop.clone(),
                cleanup: stop.clone(),
            })
        }
        Engine::Native(native) => {
            if profile.requirements.machines != 1 {
                return Err(Refusal(format!(
                    "profile {} runs a native engine on {} machines; a native engine runs on one machine",
                    profile.id, profile.requirements.machines
                )));
            }
            if let Some(problem) = native
                .artifact
                .problem()
                .or_else(|| native.program_problem())
            {
                return Err(Refusal(format!(
                    "profile {} native artifact: {problem}",
                    profile.id
                )));
            }
            if native.server.is_mlx() && profile.model.config_files.is_empty() {
                return Err(Refusal(format!(
                    "profile {} runs {label} on the pinned weights alone: it pins none of its repository's configuration, tokenizer and chat-template files (model.configFiles), and {label} loads the snapshot directory they belong in. Generate the profile again, which pins them",
                    profile.id,
                    label = native.server.label(),
                )));
            }
            if native.server == Server::Omlx {
                if !is_folder_name(&profile.served_name) {
                    return Err(Refusal(
                        ValidationError::ServedNameNotAFolder {
                            profile: profile.id.clone(),
                            served_name: profile.served_name.clone(),
                        }
                        .to_string(),
                    ));
                }
                if deployment.health_path != Server::Omlx.health_path() {
                    return Err(Refusal(
                        ValidationError::HealthBeforeLoad {
                            deployment: deployment.id.clone(),
                            server: Server::Omlx.label(),
                            path: deployment.health_path.clone(),
                            expected: Server::Omlx.health_path(),
                        }
                        .to_string(),
                    ));
                }
            }
            let ranks = Ranks::of(profile, deployment, machines)?;
            let start = native_start_script(profile, native, facts, deployment, &ranks)?;
            let stop = native_stop_script(native, deployment);
            Ok(Rendered {
                start,
                stop: Some(stop.clone()),
                cleanup: Some(stop),
            })
        }
        Engine::Container(container) => {
            if container.server.is_mlx() {
                return Err(Refusal(format!(
                    "profile {} runs {} in a container; MLX runs natively, on Apple silicon",
                    profile.id,
                    container.server.label()
                )));
            }
            if container.server == Server::Vllm
                && mounts_cache(container)
                && profile.model.config_files.is_empty()
            {
                return Err(Refusal(format!(
                    "profile {} runs vLLM on the pinned weights alone: it pins none of its repository's configuration, tokenizer and chat-template files (model.configFiles), and its container reaches only the pinned files, read-only, so vLLM could not load it. Generate or import the profile again, which pins them",
                    profile.id
                )));
            }
            let ranks = Ranks::of(profile, deployment, machines)?;
            let start = start_script(profile, container, deployment, &ranks)?;
            let stop = stop_script(&ranks, deployment);
            Ok(Rendered {
                start,
                stop: Some(stop.clone()),
                cleanup: Some(stop),
            })
        }
    }
}

pub(super) fn validate_weight_pins(profile: &InferenceProfile) -> Result<(), Refusal> {
    for (index, weight) in profile.model.weights.iter().enumerate() {
        if let Some(problem) = weight.problem() {
            return Err(Refusal(format!(
                "profile {} weight file {index}: {problem}",
                profile.id
            )));
        }
    }
    for (index, file) in profile.model.config_files.iter().enumerate() {
        if let Some(problem) = file.problem() {
            return Err(Refusal(format!(
                "profile {} config file {index}: {problem}",
                profile.id
            )));
        }
    }
    if let Some(problem) = profile.draft_problems().into_iter().next() {
        return Err(Refusal(
            ValidationError::BadDraft {
                profile: profile.id.clone(),
                problem,
            }
            .to_string(),
        ));
    }
    Ok(())
}
