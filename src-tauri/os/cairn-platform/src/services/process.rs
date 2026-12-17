//! Process spawning service for external command execution.
//!
//! Abstracts process spawning to enable testing without real subprocesses.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(unix)]
use std::os::unix::process::CommandExt;

#[cfg(any(test, feature = "test-utils"))]
use mockall::automock;

use cairn_sandbox::Confinement;

pub use crate::priority::SpawnPriority;
#[cfg(test)]
use cairn_sandbox::SandboxPolicy;

pub use super::inherited_secret::InheritedSecret;

/// Configuration for spawning a process.
#[derive(Debug, Clone)]
pub struct SpawnConfig {
    pub program: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub env: HashMap<String, String>,
    pub capture_stdout: bool,
    pub capture_stderr: bool,
    pub(super) capture_stdin: bool,
    /// What this spawn is wrapped in. Defaults to `Unconfined`, Cairn's own
    /// process; an agent spawn states `CredentialFloor` or `Fenced`.
    pub confinement: Confinement,
    /// Environment variables to explicitly REMOVE from the inherited process env
    /// before spawn. Applied after the `env` overlay in `build_command`, so a
    /// removal is unconditional (it wins over both inheritance and the overlay).
    /// Used to strip a host dev-instance's build-target routing
    /// (`crate::env::DEV_INSTANCE_ROUTING_ENV`) so a worktree command builds into
    /// its own target dir rather than the shared one.
    pub env_remove: Vec<String>,
    /// A secret the child reads from an inherited descriptor instead of its
    /// environment. Only `spawn` delivers one, only on Unix, and only to an
    /// unconfined spawn; anything else that carries one is refused.
    pub inherited_secret: Option<InheritedSecret>,
    /// The CPU priority the process starts at. Only `spawn` applies one; a
    /// run to completion that asks for one is refused.
    pub priority: SpawnPriority,
}

impl SpawnConfig {
    pub fn new(program: &str) -> Self {
        Self {
            program: program.to_string(),
            args: Vec::new(),
            cwd: None,
            env: HashMap::new(),
            capture_stdout: true,
            capture_stderr: true,
            capture_stdin: false,
            confinement: Confinement::Unconfined,
            env_remove: Vec::new(),
            inherited_secret: None,
            priority: SpawnPriority::Inherited,
        }
    }

    /// Start the process at `priority`.
    pub fn priority(mut self, priority: SpawnPriority) -> Self {
        self.priority = priority;
        self
    }

    /// Hand the child `secret` on an inherited descriptor.
    pub fn inherited_secret(mut self, secret: InheritedSecret) -> Self {
        self.inherited_secret = Some(secret);
        self
    }

    /// Say what this spawn is wrapped in.
    pub fn confinement(mut self, confinement: Confinement) -> Self {
        self.confinement = confinement;
        self
    }

    pub fn stdin(mut self, capture: bool) -> Self {
        self.capture_stdin = capture;
        self
    }

    pub fn arg(mut self, arg: &str) -> Self {
        self.args.push(arg.to_string());
        self
    }

    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.args
            .extend(args.into_iter().map(|s| s.as_ref().to_string()));
        self
    }

    pub fn cwd(mut self, dir: &str) -> Self {
        self.cwd = Some(dir.to_string());
        self
    }

    pub fn env(mut self, key: &str, value: &str) -> Self {
        self.env.insert(key.to_string(), value.to_string());
        self
    }

    /// Mark an environment variable for removal from the inherited env before
    /// spawn. Applied after the `env` overlay in `build_command`, so the removal
    /// is unconditional.
    pub fn env_remove(mut self, key: &str) -> Self {
        self.env_remove.push(key.to_string());
        self
    }
}

/// Trait for a running child process.
///
/// This abstraction allows tests to inject fake process behavior.
pub trait ChildProcess: Send {
    /// Get the process ID.
    fn id(&self) -> u32;

    /// Take stdout for reading (can only be called once).
    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>>;

    /// Take stderr for reading (can only be called once).
    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>>;

    /// Take stdin for writing (can only be called once).
    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>>;

    /// Check if the process has exited without blocking.
    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>>;

    /// Kill the process.
    fn kill(&mut self) -> std::io::Result<()>;

    /// Ask the process itself (not its group) to stop what it is doing, the
    /// way Ctrl-C would: SIGINT on Unix. For a CLI whose only interrupt is the
    /// signal. A process that cannot be signalled says so.
    fn interrupt(&mut self) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "this process cannot be interrupted",
        ))
    }
}

/// Kill `child` and wait, at most `bound`, for the kernel to reap it. Answers
/// whether it was reaped: only then is the process provably gone, rather than
/// signalled and perhaps still holding what it had open.
pub fn kill_and_reap(child: &mut dyn ChildProcess, bound: std::time::Duration) -> bool {
    let _ = child.kill();
    let deadline = std::time::Instant::now() + bound;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return true,
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            _ => return false,
        }
    }
}

/// RAII guard that SIGKILLs an inline command's process group if it is dropped
/// while still armed.
///
/// This ties process lifetime to the awaiting request future: if the future is
/// dropped mid-wait (client disconnect, MCP cancel, handler abort), `Drop`
/// reaps the whole tree — the cancellation-propagation fix. Disarm on normal
/// completion, on an explicit self-kill, or on promotion (when ownership of the
/// process moves to a terminal session whose own kill path reaps it later).
pub struct KillOnDrop {
    child: Arc<Mutex<Box<dyn ChildProcess>>>,
    armed: AtomicBool,
}

impl KillOnDrop {
    pub fn new(child: Arc<Mutex<Box<dyn ChildProcess>>>) -> Self {
        Self {
            child,
            armed: AtomicBool::new(true),
        }
    }

    /// Transfer ownership away from this guard so `Drop` does not reap.
    pub fn disarm(&self) {
        self.armed.store(false, Ordering::SeqCst);
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if self.armed.load(Ordering::SeqCst) {
            // `kill()` SIGKILLs the whole process group; ESRCH on an
            // already-dead group is harmless.
            if let Ok(mut c) = self.child.lock() {
                let _ = c.kill();
            }
        }
    }
}

/// Result of running a command to completion.
#[derive(Debug, Clone, PartialEq)]
pub struct CommandOutput {
    pub success: bool,
    exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

/// Trait for spawning processes.
///
/// This abstraction allows tests to mock process spawning.
#[cfg_attr(any(test, feature = "test-utils"), automock)]
pub trait ProcessSpawner: Send + Sync {
    /// Spawn a process with the given configuration.
    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String>;

    /// Run a command to completion and return its output.
    fn run(&self, config: SpawnConfig) -> Result<CommandOutput, String>;
}

/// Production process spawner using std::process.
pub struct RealProcessSpawner;

/// Build a `Command` from a spawn config, applying the OS sandbox if present.
///
/// On macOS the argv is rewritten to run under `sandbox-exec`; on Linux a
/// landlock `pre_exec` hook is installed. The cwd and env are applied after so
/// they take effect inside the wrapped invocation. An `Err` is the sandbox's
/// refusal to spawn under the config's confinement, with its reason.
pub(super) fn build_command(config: &SpawnConfig) -> Result<std::process::Command, String> {
    let (program, args) = config.confinement.wrap_argv(&config.program, &config.args);

    // Resolve against the PATH the child will actually carry, so an overlay
    // PATH (the agent shell's, with the Cairn bin dir first) picks the same
    // program a forked lookup would have.
    let search_path = config
        .env
        .get("PATH")
        .map(String::as_str)
        .unwrap_or_else(|| crate::env::get_user_path());
    let mut cmd = crate::env::command_on_path(&program, search_path);
    cmd.args(&args);

    if let Some(ref cwd) = config.cwd {
        cmd.current_dir(cwd);
    }

    for (key, value) in &config.env {
        cmd.env(key, value);
    }

    // Explicit removals are applied last so they win over both the inherited env
    // and the overlay above — a spawned worktree command must not carry a host
    // dev-instance's build-target routing (see `SpawnConfig::env_remove`).
    for key in &config.env_remove {
        cmd.env_remove(key);
    }

    if config.confinement.is_fenced() {
        // Mark fenced spawns so client tooling (e.g. the rustc cache wrapper)
        // never auto-starts a daemon that would inherit this confinement. Which
        // daemon a spawn may USE is a separate question, answered by the
        // build-service client env injected into `config.env` at the spawn seam
        // (see `config::build_services::MANAGED_BUILD_ROOTS`).
        cmd.env("CAIRN_SANDBOXED", "1");
    }

    config
        .confinement
        .install_pre_exec(&mut cmd)
        .map_err(|e| format!("Failed to spawn process: {e}"))?;

    // Windows takes a priority class at creation. Unix has no spawn attribute
    // for a nice, so `spawn` applies it once the child exists
    // (`priority::apply_to_spawned_group`).
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        let priority = crate::priority::creation_flags(config.priority);
        if priority != 0 {
            // Replaces the flags `command_on_path` set, so they are restated.
            cmd.creation_flags(crate::env::CREATE_NO_WINDOW | priority);
        }
    }

    Ok(cmd)
}

/// Lower the group a spawn just started to its configured priority. Best
/// effort: a refusal leaves the child at this process's priority, which the
/// session surface then shows, and is not worth failing a launch over.
#[cfg(unix)]
pub(super) fn apply_spawn_priority(pgid: u32, config: &SpawnConfig) {
    if let Err(error) = crate::priority::apply_to_spawned_group(pgid, config.priority) {
        log::warn!(
            "could not lower {}'s CPU priority (pid {pgid}): {error}",
            config.program
        );
    }
}

impl ProcessSpawner for RealProcessSpawner {
    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        if let Some(secret) = &config.inherited_secret {
            return super::inherited_secret::spawn(&config, secret);
        }
        let mut cmd = build_command(&config)?;

        if config.capture_stdout {
            cmd.stdout(Stdio::piped());
        }
        if config.capture_stderr {
            cmd.stderr(Stdio::piped());
        }
        if config.capture_stdin {
            cmd.stdin(Stdio::piped());
        }

        #[cfg(unix)]
        {
            // Put spawned commands in their own process group so `kill()` can
            // cancel shell-launched descendants (e.g. `npm install`, `bun build`),
            // not just the wrapper shell process.
            cmd.process_group(0);
        }

        let child = crate::process::observed_spawn(&mut cmd)
            .map_err(|e| format!("Failed to spawn process: {}", e))?;
        #[cfg(unix)]
        apply_spawn_priority(child.id(), &config);

        Ok(Box::new(RealChildProcess { child }))
    }

    fn run(&self, config: SpawnConfig) -> Result<CommandOutput, String> {
        if config.inherited_secret.is_some() {
            return Err("an inherited secret is delivered only by spawn".to_string());
        }
        if config.priority != SpawnPriority::Inherited {
            return Err("a spawn priority is applied only by spawn".to_string());
        }
        let mut cmd = build_command(&config)?;

        let output = crate::process::observed_output(&mut cmd)
            .map_err(|e| format!("Failed to run command: {}", e))?;

        Ok(CommandOutput {
            success: output.status.success(),
            exit_code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).to_string(),
            stderr: String::from_utf8_lossy(&output.stderr).to_string(),
        })
    }
}

/// Production child process wrapper.
pub struct RealChildProcess {
    child: Child,
}

impl ChildProcess for RealChildProcess {
    fn id(&self) -> u32 {
        self.child.id()
    }

    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.child
            .stdout
            .take()
            .map(|s| Box::new(BufReader::new(s)) as Box<dyn BufRead + Send>)
    }

    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.child
            .stderr
            .take()
            .map(|s| Box::new(BufReader::new(s)) as Box<dyn BufRead + Send>)
    }

    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        self.child
            .stdin
            .take()
            .map(|s| Box::new(s) as Box<dyn Write + Send>)
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }

    fn kill(&mut self) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            let pgid = nix::unistd::Pid::from_raw(self.child.id() as i32);
            match nix::sys::signal::killpg(pgid, nix::sys::signal::Signal::SIGKILL) {
                Ok(()) => return Ok(()),
                Err(err) => {
                    log::debug!("failed to kill process group {}: {}", self.child.id(), err);
                }
            }
        }
        self.child.kill()
    }

    /// SIGINT to the process alone. A child already reaped is not signalled:
    /// its pid may since belong to another process.
    #[cfg(unix)]
    fn interrupt(&mut self) -> std::io::Result<()> {
        if self.child.try_wait()?.is_some() {
            return Ok(());
        }
        let pid = nix::unistd::Pid::from_raw(self.child.id() as i32);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT).map_err(std::io::Error::from)
    }
}

/// Mock child process for testing.
///
/// Provides fake stdout content and configurable exit behavior.
#[cfg(any(test, feature = "test-utils"))]
pub struct MockChildProcess {
    id: u32,
    stdout_content: Option<Vec<String>>,
    stderr_content: Option<Vec<String>>,
    stdin_buffer: Option<std::sync::Arc<std::sync::Mutex<Vec<u8>>>>,
    exited: bool,
    exit_code: i32,
}

#[cfg(any(test, feature = "test-utils"))]
impl MockChildProcess {
    /// Create a mock process with given stdout lines.
    pub fn with_stdout(id: u32, lines: Vec<String>) -> Self {
        Self {
            id,
            stdout_content: Some(lines),
            stderr_content: Some(Vec::new()),
            stdin_buffer: Some(std::sync::Arc::new(std::sync::Mutex::new(Vec::new()))),
            exited: false,
            exit_code: 0,
        }
    }

    /// Create a mock process that immediately exits with error.
    pub fn failing(id: u32, stderr: &str, exit_code: i32) -> Self {
        Self {
            id,
            stdout_content: Some(Vec::new()),
            stderr_content: Some(vec![stderr.to_string()]),
            stdin_buffer: Some(std::sync::Arc::new(std::sync::Mutex::new(Vec::new()))),
            exited: true,
            exit_code,
        }
    }

    /// Mark the process as exited.
    pub fn set_exited(&mut self) {
        self.exited = true;
    }
}

/// Mock stdin writer that captures data to a shared buffer.
#[cfg(any(test, feature = "test-utils"))]
struct MockStdinWriter {
    buffer: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Write for MockStdinWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut guard = self.buffer.lock().unwrap();
        guard.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl ChildProcess for MockChildProcess {
    fn id(&self) -> u32 {
        self.id
    }

    fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.stdout_content.take().map(|lines| {
            let content = lines.join("\n");
            Box::new(std::io::Cursor::new(content)) as Box<dyn BufRead + Send>
        })
    }

    fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
        self.stderr_content.take().map(|lines| {
            let content = lines.join("\n");
            Box::new(std::io::Cursor::new(content)) as Box<dyn BufRead + Send>
        })
    }

    fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        self.stdin_buffer
            .take()
            .map(|buffer| Box::new(MockStdinWriter { buffer }) as Box<dyn Write + Send>)
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if self.exited {
            #[cfg(unix)]
            let status = {
                use std::os::unix::process::ExitStatusExt;
                ExitStatus::from_raw((self.exit_code & 0xff) << 8)
            };
            #[cfg(windows)]
            let status = {
                use std::os::windows::process::ExitStatusExt;
                ExitStatus::from_raw(self.exit_code as u32)
            };
            Ok(Some(status))
        } else {
            Ok(None)
        }
    }

    fn kill(&mut self) -> std::io::Result<()> {
        self.exited = true;
        Ok(())
    }
}

/// Test process spawner that records calls and returns inert success values.
///
/// Unlike the `mockall`-generated [`MockProcessSpawner`], this spawner has a
/// permissive default: unexpected spawns become inspectable records rather than
/// panics. Use it in higher-level harness tests where process startup is an
/// incidental side effect and the assertion should live near the orchestration
/// behavior under test.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Clone, Default)]
pub struct RecordingProcessSpawner {
    spawned: Arc<Mutex<Vec<SpawnConfig>>>,
    ran: Arc<Mutex<Vec<SpawnConfig>>>,
}

#[cfg(any(test, feature = "test-utils"))]
impl RecordingProcessSpawner {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn spawned(&self) -> Vec<SpawnConfig> {
        self.spawned.lock().unwrap().clone()
    }

    pub fn ran(&self) -> Vec<SpawnConfig> {
        self.ran.lock().unwrap().clone()
    }

    pub fn spawn_count(&self) -> usize {
        self.spawned.lock().unwrap().len()
    }

    pub fn run_count(&self) -> usize {
        self.ran.lock().unwrap().len()
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl ProcessSpawner for RecordingProcessSpawner {
    fn spawn(&self, config: SpawnConfig) -> Result<Box<dyn ChildProcess>, String> {
        let mut spawned = self.spawned.lock().unwrap();
        spawned.push(config);
        let id = spawned.len() as u32;
        Ok(Box::new(MockChildProcess::with_stdout(id, Vec::new())))
    }

    fn run(&self, config: SpawnConfig) -> Result<CommandOutput, String> {
        self.ran.lock().unwrap().push(config);
        Ok(CommandOutput {
            success: true,
            exit_code: Some(0),
            stdout: String::new(),
            stderr: String::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawn_config_builder() {
        let config = SpawnConfig::new("echo")
            .arg("hello")
            .args(vec!["world", "!"])
            .cwd("/tmp")
            .env("KEY", "value")
            .env_remove("DROP");

        assert_eq!(config.program, "echo");
        assert_eq!(config.args, vec!["hello", "world", "!"]);
        assert_eq!(config.cwd, Some("/tmp".to_string()));
        assert_eq!(config.env.get("KEY"), Some(&"value".to_string()));
        assert_eq!(config.env_remove, vec!["DROP".to_string()]);
    }

    #[test]
    fn mock_child_process_stdout() {
        let mut mock =
            MockChildProcess::with_stdout(123, vec!["line 1".to_string(), "line 2".to_string()]);

        assert_eq!(mock.id(), 123);

        let stdout = mock.take_stdout().unwrap();
        let lines: Vec<String> = stdout.lines().map(|l| l.unwrap()).collect();
        assert_eq!(lines, vec!["line 1", "line 2"]);

        // Second call returns None
        assert!(mock.take_stdout().is_none());
    }

    #[test]
    fn mock_child_process_try_wait() {
        let mut mock = MockChildProcess::with_stdout(1, vec![]);

        // Not exited yet
        assert!(mock.try_wait().unwrap().is_none());

        // Mark as exited
        mock.set_exited();
        assert!(mock.try_wait().unwrap().is_some());
    }

    #[test]
    fn mock_child_process_preserves_exit_code_without_host_commands() {
        for code in [0, 1, 7] {
            let mut mock = MockChildProcess::failing(1, "", code);
            let status = mock.try_wait().unwrap().expect("exited mock");
            assert_eq!(status.code(), Some(code));
            assert_eq!(status.success(), code == 0);
        }
    }

    #[test]
    fn mock_child_process_kill() {
        let mut mock = MockChildProcess::with_stdout(1, vec![]);

        assert!(mock.try_wait().unwrap().is_none());
        mock.kill().unwrap();
        assert!(mock.try_wait().unwrap().is_some());
    }

    // The real spawner honors a SandboxPolicy end-to-end: an out-of-worktree
    // write is blocked by the kernel. macOS-only (sandbox-exec present).
    #[cfg(target_os = "macos")]
    #[test]
    fn real_spawner_blocks_out_of_worktree_write() {
        use super::SandboxPolicy;
        use tempfile::tempdir;

        let wt = tempdir().unwrap();
        let outside = tempdir().unwrap();
        let escape = outside.path().join("escape.txt");
        let policy = SandboxPolicy {
            worktree: wt.path().to_path_buf(),
            writable_extra: vec![],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            violation_tag: cairn_sandbox::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: cairn_sandbox::withheld_from_fenced_runs(),
        };
        let cfg = SpawnConfig::new("/bin/bash")
            .args(["-c".to_string(), format!("echo x > {}", escape.display())])
            .confinement(Confinement::Fenced(policy));
        let out = RealProcessSpawner.run(cfg).unwrap();
        assert!(!out.success, "out-of-worktree write must be denied");
        assert!(!escape.exists(), "escape file must not be created");
    }

    #[test]
    fn build_command_sets_cairn_sandboxed_only_when_confined() {
        use super::SandboxPolicy;
        use std::collections::HashMap;

        let envs = |cmd: &std::process::Command| -> HashMap<String, String> {
            cmd.get_envs()
                .filter_map(|(k, v)| Some((k.to_str()?.to_string(), v?.to_str()?.to_string())))
                .collect()
        };

        // Sandboxed spawn: CAIRN_SANDBOXED=1 plus the injected service env.
        let policy = SandboxPolicy {
            worktree: std::path::PathBuf::from("/work/wt"),
            writable_extra: vec![],
            deny_read: vec![],
            writable_regex: vec![],
            worktree_writable: true,
            socket_resolvable: vec![],
            control_sockets: Vec::new(),
            readable_extra: vec![],
            violation_tag: cairn_sandbox::ViolationTag::fresh(),
            reach: Default::default(),
            withheld_logins: cairn_sandbox::withheld_from_fenced_runs(),
        };
        let cfg = SpawnConfig::new("echo")
            .env("SCCACHE_SERVER_PORT", "4226")
            .confinement(Confinement::Fenced(policy));
        let confined = envs(&build_command(&cfg).unwrap());
        assert_eq!(
            confined.get("CAIRN_SANDBOXED").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            confined.get("SCCACHE_SERVER_PORT").map(String::as_str),
            Some("4226")
        );

        // Unsandboxed spawn: CAIRN_SANDBOXED is absent.
        let plain = envs(&build_command(&SpawnConfig::new("echo")).unwrap());
        assert!(!plain.contains_key("CAIRN_SANDBOXED"));
    }

    /// A spawn whose PATH carries a relative entry finds the program under the
    /// working directory it was given, ahead of an absolute fallback later in
    /// PATH, exactly as a lookup made by the child itself would.
    #[cfg(unix)]
    #[test]
    fn a_relative_path_entry_resolves_against_the_spawn_cwd() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let project = temp.path().join("project");
        let fallback = temp.path().join("fallback");
        std::fs::create_dir_all(project.join("bin")).unwrap();
        std::fs::create_dir_all(&fallback).unwrap();
        for (path, says) in [
            (project.join("bin/probe-tool"), "project"),
            (fallback.join("probe-tool"), "fallback"),
        ] {
            std::fs::write(&path, format!("#!/bin/sh\nprintf {says}\n")).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let output = RealProcessSpawner
            .run(
                SpawnConfig::new("probe-tool")
                    .cwd(&project.display().to_string())
                    .env("PATH", &format!("bin:{}", fallback.display())),
            )
            .unwrap();
        assert!(output.success, "{}", output.stderr);
        assert_eq!(output.stdout, "project");
    }

    #[test]
    fn build_command_applies_env_removals() {
        // Removals are recorded on the Command as (key, None) and win over the
        // additive overlay, so a spawned worktree command never carries an
        // inherited var it explicitly dropped.
        let cfg = SpawnConfig::new("echo")
            .env("KEEP", "1")
            .env_remove("CARGO_TARGET_DIR")
            .env_remove("CAIRN_INSTANCE");
        let cmd = build_command(&cfg).unwrap();

        let mut removed: Vec<String> = cmd
            .get_envs()
            .filter(|(_, v)| v.is_none())
            .map(|(k, _)| k.to_string_lossy().into_owned())
            .collect();
        removed.sort();
        assert_eq!(
            removed,
            vec!["CAIRN_INSTANCE".to_string(), "CARGO_TARGET_DIR".to_string()]
        );

        let kept = cmd
            .get_envs()
            .any(|(k, v)| k == "KEEP" && v == Some(std::ffi::OsStr::new("1")));
        assert!(kept, "additive env must survive alongside removals");
    }

    #[test]
    fn mock_process_spawner() {
        let mut mock_spawner = MockProcessSpawner::new();
        mock_spawner.expect_spawn().returning(|config| {
            Ok(Box::new(MockChildProcess::with_stdout(
                42,
                vec![format!("Running: {}", config.program)],
            )))
        });

        let config = SpawnConfig::new("test-program");
        let mut child = mock_spawner.spawn(config).unwrap();

        assert_eq!(child.id(), 42);

        let stdout = child.take_stdout().unwrap();
        let line = stdout.lines().next().unwrap().unwrap();
        assert!(line.contains("test-program"));
    }

    #[test]
    fn recording_process_spawner_records_without_expectations() {
        let spawner = RecordingProcessSpawner::new();

        let child = spawner
            .spawn(SpawnConfig::new("unexpected-spawn").arg("--flag"))
            .unwrap();
        let output = spawner.run(SpawnConfig::new("unexpected-run")).unwrap();

        assert_eq!(child.id(), 1);
        assert!(output.success);
        assert_eq!(spawner.spawned()[0].program, "unexpected-spawn");
        assert_eq!(spawner.spawned()[0].args, vec!["--flag"]);
        assert_eq!(spawner.ran()[0].program, "unexpected-run");
    }

    #[cfg(unix)]
    #[test]
    fn kill_on_drop_reaps_when_armed() {
        let child = RealProcessSpawner
            .spawn(SpawnConfig::new("/bin/sh").args(["-c".to_string(), "sleep 30".to_string()]))
            .unwrap();
        let shared = Arc::new(Mutex::new(child));
        {
            let _guard = KillOnDrop::new(shared.clone());
        } // dropped while armed -> SIGKILLs the group
        std::thread::sleep(std::time::Duration::from_millis(300));
        let mut c = shared.lock().unwrap();
        assert!(
            c.try_wait().unwrap().is_some(),
            "armed KillOnDrop should have reaped the child"
        );
    }

    #[cfg(unix)]
    #[test]
    fn kill_on_drop_is_noop_when_disarmed() {
        let child = RealProcessSpawner
            .spawn(SpawnConfig::new("/bin/sh").args(["-c".to_string(), "sleep 30".to_string()]))
            .unwrap();
        let shared = Arc::new(Mutex::new(child));
        {
            let guard = KillOnDrop::new(shared.clone());
            guard.disarm();
        }
        std::thread::sleep(std::time::Duration::from_millis(300));
        let mut c = shared.lock().unwrap();
        assert!(
            c.try_wait().unwrap().is_none(),
            "disarmed KillOnDrop must not kill the child"
        );
        let _ = c.kill();
    }
}
