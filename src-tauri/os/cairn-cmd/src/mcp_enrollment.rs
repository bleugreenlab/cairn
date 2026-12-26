use std::fs::{File, OpenOptions};
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::json;

use crate::{cli, invoke_client::InvokeClient, mcp_registration};

#[derive(clap::Subcommand)]
pub(crate) enum McpCommand {
    /// Enroll an outside agent for correspondence and register Cairn in its MCP config.
    Install {
        #[arg(value_parser = ["claude", "codex", "agy"])]
        agent: String,
        /// Display name for the client in Settings.
        #[arg(long)]
        name: Option<String>,
        #[arg(long, hide = true)]
        desktop: bool,
    },
    /// Revoke an outside agent's Cairn client and remove its MCP registration.
    Uninstall {
        #[arg(value_parser = ["claude", "codex", "agy"])]
        agent: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Enrollment {
    key_file: PathBuf,
}

fn lock_registration() -> Result<File, String> {
    let path = cairn_common::paths::cairn_home().join("mcp-enrollment.lock");
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(|error| {
            format!(
                "Cannot open {} to lock MCP registration: {error}",
                path.display()
            )
        })?;
    if !cairn_common::kernel_lock::try_lock_exclusive(&file)
        .map_err(|error| format!("Cannot lock MCP registration: {error}"))?
    {
        return Err(
            "Another Cairn MCP install or uninstall is in progress. Try again once it finishes."
                .into(),
        );
    }
    Ok(file)
}

pub(crate) async fn run(command: &McpCommand) -> Result<(), String> {
    if cli::in_run_environment() {
        return Err("MCP enrollment cannot run inside a Cairn run. Use your own terminal.".into());
    }
    if cli::client_key_file().is_some() {
        return Err(
            "MCP enrollment uses the local operator credential, not a client key file.".into(),
        );
    }
    let client = InvokeClient::local_operator()?;
    let _registration_lock = lock_registration()?;
    match command {
        McpCommand::Install {
            agent,
            name,
            desktop,
        } => {
            let preflight_agent = agent.clone();
            tokio::task::spawn_blocking(move || mcp_registration::preflight(&preflight_agent))
                .await
                .map_err(|error| error.to_string())??;
            let result: Enrollment = client
                .invoke(
                    "install_local_mcp_client",
                    json!({ "agent": agent, "name": name, "desktop": desktop }),
                )
                .await?;
            let registration_agent = agent.clone();
            tokio::task::spawn_blocking(move || {
                mcp_registration::install(&registration_agent, &result.key_file)
            })
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| format!(
                "The Cairn client is enrolled, but registration failed: {error}. Retry cairn mcp install {agent}, or revoke it with cairn mcp uninstall {agent}."
            ))?;
            println!("Cairn enrolled and registered {agent} for correspondence.");
        }
        McpCommand::Uninstall { agent } => {
            client
                .invoke::<()>("uninstall_local_mcp_client", json!({ "agent": agent }))
                .await?;
            let registration_agent = agent.clone();
            tokio::task::spawn_blocking(move || mcp_registration::uninstall(&registration_agent))
                .await
                .map_err(|error| error.to_string())?
                .map_err(|error| format!(
                    "The Cairn client is revoked, but registration cleanup failed: {error}. Retry cairn mcp uninstall {agent}."
                ))?;
            println!("Cairn revoked and deregistered {agent}.");
        }
    }
    Ok(())
}
