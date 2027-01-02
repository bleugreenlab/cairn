use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cairn_common::executor_protocol::{
    ExecutorSelector, OwnerDeathPolicy, ProcessSandboxMode, ResidencyFootprint,
    ResidentProcessCwdRoot, ResidentProcessEventKind, ResidentProcessStatus, ResidentProcessStream,
    ResidentStreamFraming, SecretEnv,
};
use cairn_core::config::mcp_servers::McpServerConfig;
use cairn_core::security::Sanitizer;
use cairn_fleet::lease_residency::LeaseResidency;
use cairn_fleet::output_guard::is_released_tail;
use cairn_fleet::service_placement::{
    acquire_service_lease, ResidentLaunch, ResidentSubscription, ServiceIdentity, ServiceLease,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;

use super::launch::StdioLaunch;
use super::stdio_process::{log_stderr_line, ProcessWatch, ServerProcess};

const PROCESS_KEY: &str = "mcp-server";
const PROCESS_ROLE: &str = "MCP server";
const STREAM_CAPACITY: usize = 64 * 1024;

pub(super) const UNREAD_OUTPUT_LIMIT: usize = 64 * 1024 * 1024;

const UNREAD_OUTPUT_STOP: &str = "too much of its output was waiting unread";

const RELEASED_STOP: &str = "its connection was released";

const STOP_CONFIRMATION: Duration = Duration::from_secs(20);

// WHY: each agent session starts its own server, so a burst must weigh something at admission before
// the machine has measured any of it.
const FOOTPRINT: ResidencyFootprint = ResidencyFootprint {
    memory_bytes: 64 * 1024 * 1024,
    disk_growth_bytes: 0,
};

const DEATH_POLICY: OwnerDeathPolicy = OwnerDeathPolicy {
    heartbeat_timeout_ms: 90_000,
    reclaim_grace_ms: 30_000,
};

pub(super) fn refusal(
    config: &McpServerConfig,
    substituted_secret: Option<&'static str>,
) -> Option<String> {
    if let Some(error) = config.executor_error() {
        return Some(error);
    }
    if let Some(mark) = &config.fleet_launch {
        return Some(format!(
            "machine service `{}` is set to run on `{}` in the orchestrator's own account; select \
             an enrolled machine for it instead",
            mark.service_key, mark.machine
        ));
    }
    if config.agent_plugin_runtime.is_some() {
        return Some(
            "it belongs to an agent plugin whose files are installed only in the orchestrator's \
             home, so no other machine can run it; install the program on a machine and add it as \
             an ordinary stdio server"
                .to_string(),
        );
    }
    if config.env.contains_key("PATH") {
        return Some(
            "its `env` sets `PATH`, but a program on another machine runs with that machine's own \
             `PATH`; remove it and give `command` as an absolute path"
                .to_string(),
        );
    }
    if config
        .cwd
        .as_deref()
        .is_some_and(|cwd| !Path::new(cwd).is_absolute())
    {
        return Some("its `cwd` must be an absolute path on the machine that runs it".to_string());
    }
    substituted_secret
        .or_else(|| visible_secret(config))
        .map(|field| {
            format!(
                "its `{field}` contains a secret, which process listings on another machine would \
             show; pass it in `env` instead"
            )
        })
}

// WHY: catches a registered secret typed into the configuration itself, which the broker did not
// substitute and so cannot name.
fn visible_secret(config: &McpServerConfig) -> Option<&'static str> {
    let holds_secret = |text: &str| {
        let mut sanitizer = Sanitizer::exact();
        !sanitizer.is_noop() && sanitizer.text(text) != text
    };
    if config.command.as_deref().is_some_and(holds_secret) {
        return Some("command");
    }
    if config.args.iter().any(|arg| holds_secret(arg)) {
        return Some("args");
    }
    config
        .cwd
        .as_deref()
        .is_some_and(holds_secret)
        .then_some("cwd")
}

fn resident_launch(launch: StdioLaunch, unread_output_limit: usize) -> ResidentLaunch {
    let (cwd_root, cwd) = match launch.cwd {
        Some(cwd) => (
            ResidentProcessCwdRoot::Absolute,
            cwd.to_string_lossy().into_owned(),
        ),
        None => (ResidentProcessCwdRoot::ResidencyScratch, String::new()),
    };
    ResidentLaunch {
        secret_env: SecretEnv(launch.env.into_iter().collect()),
        cwd,
        cwd_root,
        stdout_framing: ResidentStreamFraming::Lines,
        output_limit: Some(unread_output_limit),
        relay_only: false,
        ..ResidentLaunch::with_mode(
            launch.command,
            launch.args,
            ProcessSandboxMode::CredentialFloor,
        )
    }
}

pub(super) async fn spawn(
    server: &str,
    launch: StdioLaunch,
    executor: Option<&ExecutorSelector>,
    residency: Arc<dyn LeaseResidency>,
    unread_output_limit: usize,
) -> Result<ServerProcess, String> {
    // WHY: a project server's key begins with its checkout path, which executor listings would show.
    let name = server.rsplit('/').next().unwrap_or(server);
    let launch = resident_launch(launch, unread_output_limit);
    let id = format!("mcp-stdio/{}", uuid::Uuid::new_v4());
    let explained = |error: String| {
        error
            .replace(&format!(" for project {id}"), "")
            .replace(&id, "this server")
            .trim_end_matches('.')
            .to_string()
    };
    let lease = acquire_service_lease(
        residency,
        ServiceIdentity {
            id: &id,
            label: &format!("MCP server {name}"),
        },
        executor.cloned().unwrap_or_default(),
        FOOTPRINT,
        DEATH_POLICY,
        launch.sandbox_mode.applies_fence(),
    )
    .await
    .map_err(|error| {
        format!(
            "no enrolled machine could run it: {}. Enroll one with `cairn executor add \
             <user@host>`, or name another in the server's `executor`",
            explained(error.to_string())
        )
    })?;
    lease.spawn_renewal();
    let started = lease
        .start_resident(PROCESS_KEY, PROCESS_ROLE, &launch)
        .await;
    let machine = lease.executor_name();
    let subscription = match started {
        Ok(subscription) => subscription,
        Err(error) => {
            release(&lease).await;
            return Err(format!(
                "`{machine}` did not start it: {}. If its program or directory exists only on \
                 another machine, install it on `{machine}` or name that machine in the server's \
                 `executor`",
                explained(error.to_string())
            ));
        }
    };

    let watch = Arc::new(ProcessWatch::placed(machine));
    let (stdout, server_stdout) = tokio::io::duplex(STREAM_CAPACITY);
    let (stdin, server_stdin) = tokio::io::duplex(STREAM_CAPACITY);
    let lease = Arc::new(lease);
    let (ended, input_ended) = oneshot::channel();
    cairn_common::task::spawn(forward_input(lease.clone(), server_stdin, ended));
    cairn_common::task::spawn(supervise(
        server.to_string(),
        lease,
        subscription,
        server_stdout,
        input_ended,
        watch.clone(),
    ));
    Ok(ServerProcess {
        stdout: Box::new(stdout),
        stdin: Box::new(stdin),
        watch,
    })
}

enum InputEnd {
    Released,
    Failed(String),
}

async fn forward_input(
    lease: Arc<ServiceLease>,
    mut stdin: DuplexStream,
    ended: oneshot::Sender<InputEnd>,
) {
    let mut buffer = vec![0; STREAM_CAPACITY];
    let end = loop {
        match stdin.read(&mut buffer).await {
            Ok(0) | Err(_) => break InputEnd::Released,
            Ok(count) => {
                if let Err(error) = lease.write_input(PROCESS_KEY, &buffer[..count]).await {
                    break InputEnd::Failed(error.to_string());
                }
            }
        }
    };
    let _ = ended.send(end);
}

fn follows(last: &mut u64, sequence: u64) -> bool {
    if is_released_tail(sequence) {
        return true;
    }
    let consecutive = sequence == *last + 1;
    *last = sequence;
    consecutive
}

async fn limit_exceeded(exceeded: &mut watch::Receiver<bool>) {
    let _ = exceeded.wait_for(|exceeded| *exceeded).await;
}

async fn deliver(
    stdout: &mut DuplexStream,
    data: &[u8],
    exceeded: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        written = stdout.write_all(data) => written.is_ok(),
        () = limit_exceeded(exceeded) => false,
    }
}

async fn supervise(
    server: String,
    lease: Arc<ServiceLease>,
    mut subscription: ResidentSubscription,
    mut stdout: DuplexStream,
    mut input_ended: oneshot::Receiver<InputEnd>,
    watch: Arc<ProcessWatch>,
) {
    // WHY: closing stdout fails the call in progress, so output that must stop early is only cut
    // here, and stdout closes once the reason is recorded for that call to report.
    let mut cut = false;
    let mut exceeded = subscription.output_limit_exceeded();
    let mut last_sequence = 0;
    let mut stopped: Option<(String, Instant)> = None;
    let status = loop {
        let give_up = stopped.as_ref().map(|(_, give_up)| *give_up);
        let stop_for = tokio::select! {
            event = subscription.recv() => match event.map(|event| event.event) {
                None => break "was lost with the connection to its machine".to_string(),
                Some(ResidentProcessEventKind::Output { sequence, stream, data }) => {
                    let whole = follows(&mut last_sequence, sequence);
                    cut |= !whole;
                    match stream {
                        ResidentProcessStream::Stderr => {
                            for line in watch.push_stderr(&data) {
                                log_stderr_line(&server, line);
                            }
                        }
                        ResidentProcessStream::Stdout | ResidentProcessStream::Pty => {
                            if !cut {
                                cut = !deliver(&mut stdout, &data, &mut exceeded).await;
                            }
                        }
                    }
                    if *exceeded.borrow() {
                        Some(UNREAD_OUTPUT_STOP.to_string())
                    } else {
                        (!whole).then(|| {
                            "some of its output was lost while its machine was disconnected"
                                .to_string()
                        })
                    }
                }
                Some(ResidentProcessEventKind::State {
                    status: ResidentProcessStatus::Exited {
                        exit_code, exit_signal, executor_lost, ..
                    },
                }) => break if executor_lost {
                    "was lost with its machine's executor".to_string()
                } else {
                    cairn_common::process_exit::describe_exit(exit_code, exit_signal)
                },
                Some(ResidentProcessEventKind::StorageStopped { evidence }) => {
                    for line in watch.push_stderr(format!("{}\n", evidence.describe()).as_bytes()) {
                        log_stderr_line(&server, line);
                    }
                    None
                }
                Some(
                    ResidentProcessEventKind::State { .. }
                    | ResidentProcessEventKind::OutputEnded { .. },
                ) => None,
            },
            end = &mut input_ended, if stopped.is_none() => Some(match end {
                Ok(InputEnd::Failed(error)) => format!("it stopped accepting input ({error})"),
                Ok(InputEnd::Released) | Err(_) => RELEASED_STOP.to_string(),
            }),
            () = limit_exceeded(&mut exceeded), if stopped.is_none() => {
                Some(UNREAD_OUTPUT_STOP.to_string())
            }
            () = async {
                match give_up {
                    Some(give_up) => tokio::time::sleep_until(give_up).await,
                    None => std::future::pending().await,
                }
            } => break "its machine has not confirmed the exit".to_string(),
        };
        if let (Some(why), true) = (stop_for, stopped.is_none()) {
            let level = if why == RELEASED_STOP {
                log::Level::Debug
            } else {
                log::Level::Warn
            };
            log::log!(
                level,
                "stopping MCP server '{server}' on {}: {why}",
                lease.executor_name()
            );
            if let Err(error) = lease.stop_resident(PROCESS_KEY).await {
                log::warn!(
                    "MCP server '{server}' could not be stopped on {}: {error}",
                    lease.executor_name()
                );
            }
            stopped = Some((why, Instant::now() + STOP_CONFIRMATION));
        }
    };
    if let Some(line) = watch.finish_stderr() {
        log_stderr_line(&server, line);
    }
    let why = stopped
        .map(|(why, _)| why)
        .or_else(|| exceeded.borrow().then(|| UNREAD_OUTPUT_STOP.to_string()));
    watch.record_exit(match why {
        Some(why) => format!("stopped by Cairn: {why} ({status})"),
        None => status,
    });
    drop(stdout);
    release(&lease).await;
}

async fn release(lease: &ServiceLease) {
    if let Err(error) = lease.release().await {
        log::warn!(
            "could not release an MCP server's place on {}: {error}",
            lease.executor_name()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(config: serde_json::Value) -> McpServerConfig {
        serde_json::from_value(config).unwrap()
    }

    #[test]
    fn a_server_another_machine_cannot_run_is_refused_with_what_to_change() {
        for (config, expected) in [
            (
                serde_json::json!({"command": "srv", "env": {"PATH": "/opt/bin"}}),
                "absolute path",
            ),
            (
                serde_json::json!({"command": "srv", "cwd": "tools"}),
                "`cwd` must be an absolute path",
            ),
            (
                serde_json::json!({"command": "srv", "executor": {"name": "a", "os": "linux"}}),
                "name or os, never both",
            ),
        ] {
            let refused = refusal(&server(config), None).expect("refused");
            assert!(refused.contains(expected), "{refused}");
        }
        assert_eq!(
            refusal(
                &server(serde_json::json!({
                    "command": "srv", "cwd": "/srv", "executor": {"name": "rig"}
                })),
                None
            ),
            None
        );
    }

    #[test]
    fn a_secret_is_accepted_only_in_env() {
        use cairn_common::security::{registry, SecretCategory, SecretId, SecretMaterial};
        const TOKEN: &str = "plc-Zk39vQm27XbLw81Rt";
        let _guard = registry()
            .register(
                SecretId::new("placed-stdio-test:token"),
                SecretCategory::BatchCapability,
                "unit test",
                SecretMaterial::from_bytes(TOKEN.as_bytes()),
            )
            .expect("registerable");
        for (field, config) in [
            (
                "command",
                serde_json::json!({"command": format!("/srv/{TOKEN}")}),
            ),
            (
                "args",
                serde_json::json!({"command": "srv", "args": [format!("--key={TOKEN}")]}),
            ),
            (
                "cwd",
                serde_json::json!({"command": "srv", "cwd": format!("/{TOKEN}")}),
            ),
        ] {
            let refused = refusal(&server(config), None).expect("refused");
            assert!(refused.contains(&format!("`{field}`")), "{refused}");
            assert!(!refused.contains(TOKEN), "{refused}");
        }
        assert_eq!(
            refusal(
                &server(serde_json::json!({"command": "srv", "env": {"KEY": TOKEN}})),
                None
            ),
            None
        );
    }

    #[tokio::test]
    async fn a_reader_that_stopped_does_not_hold_the_supervisor() {
        let (mut stdout, _unread) = tokio::io::duplex(8);
        let (limit, mut exceeded) = watch::channel(false);
        let (delivered, _) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(30),
                deliver(&mut stdout, &[b'x'; 64], &mut exceeded)
            ),
            async { limit.send_replace(true) }
        );
        assert_eq!(delivered, Ok(false));
    }

    #[test]
    fn a_skipped_sequence_is_lost_output_and_a_released_tail_is_not() {
        let mut last = 0;
        assert!(follows(&mut last, 1));
        assert!(follows(&mut last, 2));
        assert!(follows(&mut last, u64::MAX));
        assert!(!follows(&mut last, 4));
        assert!(follows(&mut last, 5));
    }
}
