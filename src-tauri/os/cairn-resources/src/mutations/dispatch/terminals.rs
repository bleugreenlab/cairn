use super::super::{build_failure, payload_bool, payload_str, payload_trimmed_non_empty_str};
use super::append_payload;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_mcp::terminal;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    if matches!(
        resource,
        CairnResource::NodeTerminal { .. }
            | CairnResource::ProjectTerminal { .. }
            | CairnResource::TaskTerminal { .. }
    ) && matches!(item.mode, ChangeMode::Create | ChangeMode::Append)
    {
        cairn_core::internal::authorization::fence::refuse_relay_only(
            orch,
            request.run_id.as_deref(),
            "A terminal",
        )
        .await
        .map_err(|error| build_failure(index, item, error))?;
    }
    let summary = match (resource, item.mode) {
        (
            CairnResource::NodeTerminal { slug, .. }
            | CairnResource::ProjectTerminal { slug, .. }
            | CairnResource::TaskTerminal { slug, .. },
            ChangeMode::Create,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=create requires payload"))?;
            let command =
                payload_trimmed_non_empty_str(payload, "command", &[]).ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        "payload.command is required and must be a non-empty string",
                    )
                })?;
            let description = match payload.get("description") {
                Some(value) => Some(value.as_str().ok_or_else(|| {
                    build_failure(index, item, "payload.description must be a string")
                })?),
                None => None,
            };
            let wake = match payload.get("wake") {
                Some(value) => {
                    let raw = value.as_str().ok_or_else(|| {
                        build_failure(
                            index,
                            item,
                            "payload.wake must be a string: \"exit\" or a literal output phrase",
                        )
                    })?;
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        return Err(build_failure(index, item, "payload.wake must not be empty; use \"exit\" or a literal output phrase"));
                    }
                    Some(if trimmed == "exit" {
                        terminal::TerminalWakeSpec::Exit
                    } else {
                        terminal::TerminalWakeSpec::Output(trimmed.to_string())
                    })
                }
                None => None,
            };
            let restart_policy = match payload.get("restart") {
                Some(value) => {
                    let raw = value.as_str().ok_or_else(|| {
                        build_failure(
                            index,
                            item,
                            "payload.restart must be a string: \"auto\" or \"never\"",
                        )
                    })?;
                    terminal::RestartPolicy::parse(raw.trim())
                        .map_err(|error| build_failure(index, item, error))?
                }
                None => terminal::RestartPolicy::default(),
            };
            let own_selector = match payload.get("executor") {
                Some(value) => Some(
                    cairn_core::internal::fleet::residency::parse_resident_selector(value)
                        .map_err(|error| build_failure(index, item, error))?,
                ),
                None => None,
            };
            let job_default = match (own_selector.as_ref(), resource) {
                (
                    None,
                    CairnResource::NodeTerminal {
                        project,
                        number,
                        exec_seq,
                        node_id,
                        ..
                    },
                ) => {
                    cairn_core::internal::fleet::placement_default::for_job_resource(
                        orch, project, *number, *exec_seq, node_id, None,
                    )
                    .await
                }
                (
                    None,
                    CairnResource::TaskTerminal {
                        project,
                        number,
                        exec_seq,
                        node_id,
                        task_name,
                        ..
                    },
                ) => {
                    cairn_core::internal::fleet::placement_default::for_job_resource(
                        orch,
                        project,
                        *number,
                        *exec_seq,
                        node_id,
                        Some(task_name),
                    )
                    .await
                }
                _ => None,
            };
            let (selector, node_default) =
                cairn_core::internal::fleet::placement_default::resident_selector(
                    own_selector,
                    || job_default,
                );
            if wake.is_some()
                && matches!(resource, CairnResource::ProjectTerminal { .. })
                && request.run_id.is_none()
            {
                return Err(build_failure(
                    index,
                    item,
                    "payload.wake requires an agent caller when creating a project terminal",
                ));
            }
            if dry_run {
                let wake_suffix = wake
                    .as_ref()
                    .map_or_else(String::new, terminal::TerminalWakeSpec::dry_run_suffix);
                let placement = selector.as_ref().map_or_else(String::new, |selector| {
                    format!(" on {}", selector.describe())
                });
                let source = match node_default {
                    Some(_) => " (node default)",
                    None => "",
                };
                let policy = match restart_policy {
                    terminal::RestartPolicy::Never => " (restart: never)",
                    terminal::RestartPolicy::Auto => "",
                };
                format!(
                    "Would start terminal {slug}{placement}{source}{policy}: {command}{wake_suffix}"
                )
            } else {
                cairn_core::internal::fleet::placement_default::resident_outcome(
                    node_default.as_ref(),
                    terminal::create_terminal_from_resource(
                        orch,
                        resource,
                        command,
                        description,
                        wake,
                        terminal::TerminalPlacement {
                            caller_run_id: request.run_id.as_deref(),
                            selector: selector.as_ref(),
                            restart_policy,
                        },
                    )
                    .await,
                )
                .map_err(|error| build_failure(index, item, error))?
            }
        }
        (
            CairnResource::NodeTerminal { slug, .. }
            | CairnResource::ProjectTerminal { slug, .. }
            | CairnResource::TaskTerminal { slug, .. },
            ChangeMode::Append,
        ) => {
            let payload = append_payload(index, item)?;
            let content = payload_str(payload, "content", &[])
                .ok_or_else(|| build_failure(index, item, "payload.content is required"))?;
            let submit = payload_bool(payload, "submit").unwrap_or(true);
            if dry_run {
                if submit {
                    format!("Would submit {} chars to terminal {slug}", content.len())
                } else {
                    format!("Would send {} raw chars to terminal {slug}", content.len())
                }
            } else {
                terminal::append_terminal_input(
                    orch,
                    resource,
                    content,
                    submit,
                    request.run_id.as_deref(),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?
            }
        }
        (
            CairnResource::NodeTerminal { slug, .. }
            | CairnResource::ProjectTerminal { slug, .. }
            | CairnResource::TaskTerminal { slug, .. },
            ChangeMode::Delete,
        ) => {
            if dry_run {
                format!(
                    "Would stop terminal {slug} if it is running, or remove it if it has exited"
                )
            } else {
                terminal::delete_terminal_by_resource(orch, resource)
                    .await
                    .map_err(|error| build_failure(index, item, error))?
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}
