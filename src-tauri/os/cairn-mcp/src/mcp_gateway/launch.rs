use std::collections::HashMap;

use cairn_core::config::mcp_servers::McpServerConfig;

pub(super) fn expand_plugin_placeholders(value: &str, root: &str, data: &str) -> String {
    let mut output = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(index) = rest.find("${PLUGIN_") {
        output.push_str(&rest[..index]);
        rest = &rest[index..];
        if let Some(tail) = rest.strip_prefix("${PLUGIN_ROOT}") {
            output.push_str(root);
            rest = tail;
        } else if let Some(tail) = rest.strip_prefix("${PLUGIN_DATA}") {
            output.push_str(data);
            rest = tail;
        } else {
            output.push_str("${PLUGIN_");
            rest = &rest["${PLUGIN_".len()..];
        }
    }
    output.push_str(rest);
    output
}

#[derive(Debug)]
pub(super) struct StdioLaunch {
    pub(super) command: String,
    pub(super) args: Vec<String>,
    pub(super) env: HashMap<String, String>,
    pub(super) cwd: Option<std::path::PathBuf>,
}

pub(super) fn plugin_launch_config(
    command: &str,
    config: &McpServerConfig,
) -> Result<StdioLaunch, String> {
    let Some(runtime) = &config.agent_plugin_runtime else {
        return Ok(StdioLaunch {
            command: command.to_string(),
            args: config.args.clone(),
            env: config.env.clone(),
            cwd: config.cwd.as_ref().map(Into::into),
        });
    };

    std::fs::create_dir_all(&runtime.data).map_err(|e| {
        format!(
            "Failed to create Agent Plugin data directory {:?}: {e}",
            runtime.data
        )
    })?;
    let root = runtime.root.canonicalize().map_err(|e| {
        format!(
            "Failed to resolve Agent Plugin root {:?}: {e}",
            runtime.root
        )
    })?;
    let data = runtime.data.canonicalize().map_err(|e| {
        format!(
            "Failed to resolve Agent Plugin data directory {:?}: {e}",
            runtime.data
        )
    })?;
    let root_text = root.to_string_lossy();
    let data_text = data.to_string_lossy();
    let expand = |value: &str| expand_plugin_placeholders(value, &root_text, &data_text);

    let resolved_command = if let Some(relative) = command.strip_prefix("./") {
        let candidate = root
            .join(relative)
            .canonicalize()
            .map_err(|e| format!("Failed to resolve Agent Plugin command {command:?}: {e}"))?;
        if !candidate.starts_with(&root) {
            return Err(format!(
                "Agent Plugin command {command:?} escapes the plugin root"
            ));
        }
        candidate.to_string_lossy().into_owned()
    } else {
        command.to_string()
    };
    let cwd = config
        .cwd
        .as_deref()
        .map(expand)
        .unwrap_or_else(|| root.to_string_lossy().into_owned());
    let cwd = std::path::PathBuf::from(cwd)
        .canonicalize()
        .map_err(|e| format!("Failed to resolve Agent Plugin cwd: {e}"))?;
    if !cwd.starts_with(&root) && !cwd.starts_with(&data) {
        return Err("Agent Plugin cwd escapes the plugin root and data directories".to_string());
    }
    let mut env: HashMap<String, String> = config
        .env
        .iter()
        .map(|(key, value)| (key.clone(), expand(value)))
        .collect();
    env.insert(
        "PLUGIN_ROOT".to_string(),
        root.to_string_lossy().into_owned(),
    );
    env.insert(
        "PLUGIN_DATA".to_string(),
        data.to_string_lossy().into_owned(),
    );

    Ok(StdioLaunch {
        command: resolved_command,
        args: config.args.iter().map(|arg| expand(arg)).collect(),
        env,
        cwd: Some(cwd),
    })
}

pub(super) fn stdio_command(
    command: &str,
    args: &[String],
    config: &McpServerConfig,
    search_path: &str,
) -> std::process::Command {
    let resolved = cairn_core::internal::env::command_on_path(command, search_path);
    let resolved_program = resolved.get_program().to_string_lossy().into_owned();
    let (program, args) = stdio_argv(&resolved_program, args, config);
    if program == resolved_program {
        let mut cmd = resolved;
        cmd.args(args);
        return cmd;
    }
    let mut wrapped = cairn_common::spawn::command(program);
    wrapped.args(args);
    wrapped.env("PATH", search_path);
    wrapped
}

pub(super) fn stdio_argv(
    program: &str,
    args: &[String],
    config: &McpServerConfig,
) -> (String, Vec<String>) {
    use cairn_core::internal::machine_service_launches::Confinement;
    // WHY: the credential floor has no in-process half (`install_pre_exec` applies only a
    // fence policy), so this argv wrap is the whole floor.
    if config
        .fleet_launch
        .as_ref()
        .is_some_and(|mark| mark.credential_floor)
    {
        Confinement::CredentialFloor.wrap_argv(program, args)
    } else {
        (program.to_string(), args.to_vec())
    }
}
