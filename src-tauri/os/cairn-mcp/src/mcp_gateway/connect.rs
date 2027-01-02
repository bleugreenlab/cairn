use std::sync::{Arc, Mutex};

use tokio::process::Command;

use cairn_core::config::mcp_servers::{FleetLaunchMark, McpServerConfig};
use cairn_core::internal::gateway::McpProcessExit;
use cairn_core::security::BrokeredMcpConfig;
use cairn_fleet::lease_residency::LeaseResidency;
use cairn_fleet::project_services::machine::PlacedFacade;

use super::handshake::connect_with_discover_probe;
use super::launch::{plugin_launch_config, stdio_command};
use super::placed_stdio;
use super::remote::connect_remote;
use super::slots::{Opened, EXIT_SETTLE, STDERR_SUMMARY_LINES};
use super::stdio_process::{self, ProcessWatch, ServerProcess};

pub type NeedsAuthListener = Arc<dyn Fn(&str) + Send + Sync>;

pub type LaunchListener = Arc<dyn Fn(&FleetLaunchMark, &str, Option<&str>) + Send + Sync>;

type PlacedListener<'a> = &'a (dyn Fn(&str) + Send + Sync);

pub trait StdioHost: Send + Sync {
    fn may_start_in_own_account(&self) -> bool;
    fn residency(&self) -> Arc<dyn LeaseResidency>;
    fn unread_output_limit(&self) -> usize {
        placed_stdio::UNREAD_OUTPUT_LIMIT
    }
}

pub(super) async fn connect_placed(facade: Arc<dyn PlacedFacade>) -> Result<Opened, String> {
    let server = facade.label();
    connect_with_discover_probe(&server, |_| {
        let facade = facade.clone();
        async move { facade.open().await }
    })
    .await
    .map(Opened::remote)
    .map_err(String::from)
}

pub(super) async fn connect(
    server: &str,
    brokered: &BrokeredMcpConfig,
    stdio_host: &dyn StdioHost,
    needs_auth: &NeedsAuthListener,
    launches: &LaunchListener,
    placed: PlacedListener<'_>,
    session: Option<&str>,
) -> Result<Opened, String> {
    let config = brokered.resolved_for_connect();
    match config.transport.as_str() {
        "stdio" => connect_stdio(server, brokered, stdio_host, launches, placed, session).await,
        "http" | "sse" => connect_remote(server, config, needs_auth)
            .await
            .map(Opened::remote),
        cairn_core::config::mcp_servers::MACHINE_SERVICE_TRANSPORT => Err(format!(
            "`{server}` is a machine service: Cairn reaches it per machine, not through one \
             connection; read `cairn://mcp/{server}`"
        )),
        other => Err(format!(
            "MCP server '{server}' uses unsupported transport '{other}': expected 'stdio', 'http', or 'sse'"
        )),
    }
}

async fn connect_stdio(
    server: &str,
    brokered: &BrokeredMcpConfig,
    stdio_host: &dyn StdioHost,
    launches: &LaunchListener,
    placed: PlacedListener<'_>,
    session: Option<&str>,
) -> Result<Opened, String> {
    let config = brokered.resolved_for_connect();
    let command = config
        .command
        .as_deref()
        .ok_or_else(|| format!("MCP server '{server}' (stdio) is missing a `command`"))?;
    let spawned: Mutex<Option<Arc<ProcessWatch>>> = Mutex::new(None);
    let connected = connect_with_discover_probe(server, |attempt| {
        let spawned = &spawned;
        async move {
            let process =
                stdio_transport(server, command, brokered, stdio_host, attempt.stdio_verb())
                    .await?;
            if let Some(machine) = process.watch.machine() {
                placed(machine);
            }
            if let Some(mark) = &config.fleet_launch {
                launches(mark, command, session);
            }
            *spawned.lock().unwrap() = Some(process.watch.clone());
            Ok((process.stdout, process.stdin))
        }
    })
    .await
    .map_err(String::from);
    let process = spawned.into_inner().unwrap();
    match connected {
        Ok(conn) => Ok(Opened { conn, process }),
        Err(error) => match process {
            Some(process) => match process.settle(EXIT_SETTLE).await {
                Some(exit) => Err(format!(
                    "{error} (the server process {})",
                    McpProcessExit {
                        status: exit.status,
                        at_ms: Some(exit.at_ms),
                        stderr_tail: process.stderr_tail(),
                    }
                    .summary(STDERR_SUMMARY_LINES)
                )),
                None => Err(error),
            },
            None => Err(error),
        },
    }
}

async fn stdio_transport(
    server: &str,
    command: &str,
    brokered: &BrokeredMcpConfig,
    stdio_host: &dyn StdioHost,
    action: &str,
) -> Result<ServerProcess, String> {
    let config = brokered.resolved_for_connect();
    let failed = |error: String| format!("Failed to {action} MCP server '{server}': {error}");
    if config.executor.is_none() && stdio_host.may_start_in_own_account() {
        return own_account_transport(server, command, config, failed);
    }
    if let Some(refusal) = placed_stdio::refusal(config, brokered.secret_in_listed_field()) {
        return Err(failed(refusal));
    }
    let launch = plugin_launch_config(command, config)?;
    placed_stdio::spawn(
        server,
        launch,
        config.executor.as_ref(),
        stdio_host.residency(),
        stdio_host.unread_output_limit(),
    )
    .await
    .map_err(failed)
}

fn own_account_transport(
    server: &str,
    command: &str,
    config: &McpServerConfig,
    failed: impl Fn(String) -> String,
) -> Result<ServerProcess, String> {
    let launch = plugin_launch_config(command, config)?;
    let search_path = match launch.env.get("PATH") {
        Some(path) if config.env.contains_key("PATH") => path.as_str(),
        _ => cairn_core::internal::env::get_user_path(),
    };
    let mut cmd = Command::from(stdio_command(
        &launch.command,
        &launch.args,
        config,
        search_path,
    ));
    for (key, value) in launch.env.iter().filter(|(key, _)| key.as_str() != "PATH") {
        cmd.env(key, value);
    }
    if let Some(cwd) = &launch.cwd {
        cmd.current_dir(cwd);
    }
    stdio_process::spawn(server, cmd).map_err(|error| failed(error.to_string()))
}
