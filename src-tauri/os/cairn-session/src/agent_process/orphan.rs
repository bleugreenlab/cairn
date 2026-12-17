//! Stopping agent processes orphaned by a host that died without cleaning up.
//!
//! `lifecycle::stop_agents_for_host_shutdown` covers the graceful case: a runner
//! that gets SIGTERM stops its agents before it exits. This module covers the
//! other case — SIGKILL, a panic, an OOM kill — where the runner never got the
//! chance. Its agents survive, reparented to launchd/systemd, and keep calling
//! tools that nothing records. The successor runner's ownership fence refuses
//! those calls, so the work stops being harmful; this is what stops it burning
//! tokens against a wall (CAIRN-3287).
//!
//! ## Identity is proven, not guessed
//!
//! A stale run is matched to a process by the **session argument in the
//! process's argv**: the Claude CLI is spawned with `--session-id <uuid>` (or
//! `--resume <uuid>`), a UUID match is unambiguous, and unlike a stored pid it
//! cannot be defeated by pid reuse. Deliberately no pid column exists for this
//! reason.
//!
//! The match is the whole word following one of those flags, never a substring
//! of the command line. The listing covers every process of every user on the
//! machine, so a substring match lets a short id select an unrelated process
//! whose path merely contains it (`s-j` inside `ws-j8`), and the sweep then
//! kills it.
//!
//! ## Only a host binary reaches the real process table
//!
//! [`OsProcessTable`] is constructed only at the composition root of the
//! binaries that run startup recovery, and every entry point that sweeps takes
//! its table as a parameter. Test code passes a [`RecordingProcessTable`]; the
//! `os_process_table_is_constructed_only_by_host_binaries` test below enforces
//! this over the whole workspace.
//!
//! This runs only from startup recovery, where a match is by construction
//! someone else's orphan: the stale-run reconcile matches sessions of runs that
//! predate this host's boot, and startup call recovery matches the sessions of
//! ephemeral calls whose run is already over and whose process this host never
//! registered (a call session belongs to one run and is never resumed). Calling
//! it anywhere else would risk signalling a live agent and is not supported.
//!
//! ## Shared Codex app-servers
//!
//! A shared `codex app-server` carries no session id in its argv. The pool
//! records each one durably instead (`codex_pool_servers`: pid, the process's
//! start token, and the machine's boot id), and [`reap_pool_servers`] stops
//! one a predecessor left running only when its pid AND start token still
//! match on the same machine boot: a pid reused by any other process is
//! never signalled.
//!
//! ## Known gap
//!
//! A dedicated Codex session's own `codex app-server` has neither a session id
//! in its argv nor a durable record, so it is left to the fence. An
//! Antigravity process carries only Antigravity's own conversation id
//! (`--conversation`), never Cairn's session id, so it is left to the fence
//! for the same reason.

use cairn_models::session::claude::args::{RESUME_FLAG, SESSION_ID_FLAG};

/// The flags whose following argument is the session id an agent process was
/// launched with.
const SESSION_ARGUMENT_FLAGS: [&str; 2] = [SESSION_ID_FLAG, RESUME_FLAG];

/// A running process as the sweep sees it: its pid and its full command line.
pub type ProcessEntry = (u32, String);

/// The OS interactions the sweep needs, behind a trait so a test can supply a
/// process table and observe which pids were signalled without spawning
/// anything.
pub trait ProcessTable: Send + Sync {
    /// Every running process's pid and command line. Best-effort: an
    /// unenumerable platform returns nothing rather than failing.
    fn list(&self) -> Vec<ProcessEntry>;

    /// Stop `pid`, returning whether the process is CONFIRMED gone afterwards.
    ///
    /// The return value is load-bearing, not a courtesy: its caller records
    /// `orphan_reaped` on the strength of it, and that row is the difference
    /// between a death Cairn caused and one it assumed. `false` therefore means
    /// "could not confirm" and covers every unconfirmed case — a signal that
    /// failed (no permission), a process that outlived escalation, and a pid that
    /// was already gone before the first signal (which is dead, but not by our
    /// hand). Only a process observed to disappear after a signal we sent counts.
    fn stop(&self, pid: u32) -> bool;

    /// Whether the process recorded as (`pid`, `start_token`) still runs.
    /// A table that cannot tell says so, and nothing is signalled on its
    /// word.
    fn presence(&self, _pid: u32, _start_token: &str) -> ProcessPresence {
        ProcessPresence::Unverifiable
    }

    /// Stop the process recorded as (`pid`, `start_token`), checking that
    /// identity before each signal, and answer whether it is confirmed gone.
    fn stop_verified(&self, _pid: u32, _start_token: &str) -> bool {
        false
    }
}

pub use cairn_common::process_identity::ProcessPresence;

/// A shared Codex app-server a predecessor boot recorded, as reconciliation
/// reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedPoolServer {
    pub server_id: String,
    pub pid: Option<u32>,
    pub start_token: Option<String>,
    pub boot_id: Option<String>,
    /// Whether its exit was already confirmed.
    pub exited: bool,
}

/// What [`reap_pool_servers`] did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PoolServerSweep {
    /// Servers signalled because they were provably still running.
    pub signalled: Vec<String>,
    /// Of those, the ones not confirmed gone afterwards: still running as far
    /// as anyone knows, so still charged, and retried at the next boot.
    pub unconfirmed: Vec<String>,
}

/// Stop every recorded shared server that is provably still the process it
/// was: same machine boot, same pid, same start token. Every other row
/// (another machine boot, a pid gone or reused, an identity this platform
/// cannot verify, an exit already confirmed) is settled without a signal.
/// The caller forgets every row except the unconfirmed ones.
pub fn reap_pool_servers(
    table: &dyn ProcessTable,
    servers: &[RecordedPoolServer],
    this_boot: Option<&str>,
) -> PoolServerSweep {
    let mut sweep = PoolServerSweep::default();
    for server in servers {
        if server.exited {
            continue;
        }
        if matches!((server.boot_id.as_deref(), this_boot), (Some(then), Some(now)) if then != now)
        {
            continue;
        }
        let (Some(pid), Some(token)) = (server.pid, server.start_token.as_deref()) else {
            continue;
        };
        if table.presence(pid, token) != ProcessPresence::Present {
            continue;
        }
        if table.stop_verified(pid, token) {
            log::info!(
                "orphan_reap: stopped shared Codex server {} (pid {pid})",
                server.server_id
            );
        } else {
            log::warn!(
                "orphan_reap: shared Codex server {} (pid {pid}) could not be confirmed stopped; it stays charged",
                server.server_id
            );
            sweep.unconfirmed.push(server.server_id.clone());
        }
        sweep.signalled.push(server.server_id.clone());
    }
    sweep
}

/// The `(pid, session_id)` pairs among `entries` whose command line carries one
/// of `session_ids` as its session argument, excluding this process.
///
/// Pure, so the selection is testable without any process at all. An empty
/// session id is skipped rather than considered at all.
pub fn orphans_naming_sessions(
    entries: &[ProcessEntry],
    session_ids: &[String],
    self_pid: u32,
) -> Vec<(u32, String)> {
    entries
        .iter()
        .filter(|(pid, _)| *pid != self_pid)
        .filter_map(|(pid, command)| {
            let carried = session_arguments(command);
            session_ids
                .iter()
                .find(|session_id| !session_id.is_empty() && carried.contains(&session_id.as_str()))
                .map(|session_id| (*pid, session_id.clone()))
        })
        .collect()
}

/// Every word of `command` that directly follows a session flag.
///
/// `ps` reports argv joined by spaces, so words are whitespace-separated. A
/// session id is a single word, and an argument containing spaces can at worst
/// yield extra candidate words, each of which must still equal an id exactly.
fn session_arguments(command: &str) -> Vec<&str> {
    let words: Vec<&str> = command.split_whitespace().collect();
    words
        .windows(2)
        .filter(|pair| SESSION_ARGUMENT_FLAGS.contains(&pair[0]))
        .map(|pair| pair[1])
        .collect()
}

/// Stop every running process that names one of `session_ids`, and report the
/// session ids actually signalled so their rows can record that they were
/// stopped rather than assumed dead.
pub fn reap_sessions(table: &dyn ProcessTable, session_ids: &[String]) -> Vec<String> {
    if session_ids.is_empty() {
        return Vec::new();
    }
    let orphans = orphans_naming_sessions(&table.list(), session_ids, std::process::id());
    let mut reaped = Vec::new();
    for (pid, session_id) in orphans {
        log::warn!(
            "orphan_reap: stopping pid={pid} left over from session {session_id}; \
             its host exited without stopping it"
        );
        if !table.stop(pid) {
            // Say so rather than recording a stop that did not happen. A zombie
            // we could not kill is worse news than one we could, and it must not
            // be reported as reaped.
            log::warn!(
                "orphan_reap: could NOT confirm pid={pid} (session {session_id}) stopped; \
                 it may still be running"
            );
            continue;
        }
        if !reaped.contains(&session_id) {
            reaped.push(session_id);
        }
    }
    reaped
}

/// Production table over the OS process list.
///
/// It signals real processes, so only a host binary's startup recovery
/// constructs it; see the module docs.
pub struct OsProcessTable;

#[cfg(unix)]
impl ProcessTable for OsProcessTable {
    fn list(&self) -> Vec<ProcessEntry> {
        // One `ps` covers macOS and Linux identically and needs no new
        // dependency. `pid=,command=` suppresses the header, so every line is
        // `<pid> <argv...>`.
        let output = match std::process::Command::new("ps")
            .args(["-Ao", "pid=,command="])
            .output()
        {
            Ok(output) => output,
            Err(error) => {
                log::warn!("orphan_reap: could not list processes: {error}");
                return Vec::new();
            }
        };
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| {
                let line = line.trim_start();
                let (pid, command) = line.split_once(char::is_whitespace)?;
                Some((pid.parse().ok()?, command.trim_start().to_string()))
            })
            .collect()
    }

    fn stop(&self, pid: u32) -> bool {
        use nix::sys::signal::{kill, Signal};
        use nix::unistd::Pid;
        let pid = Pid::from_raw(pid as i32);
        // A SIGTERM that cannot be delivered confirms nothing. ESRCH means the
        // process went away on its own and EPERM means it was never ours to stop;
        // neither is a stop we performed, so neither may be reported as one.
        if let Err(error) = kill(pid, Signal::SIGTERM) {
            log::warn!("orphan_reap: SIGTERM to pid={pid} failed: {error}");
            return false;
        }
        // Escalate rather than assume. Bounded tightly because this is on the
        // startup path; with graceful shutdown stopping agents there should be
        // nothing here to wait for at all.
        for _ in 0..10 {
            std::thread::sleep(std::time::Duration::from_millis(100));
            if kill(pid, None).is_err() {
                return true;
            }
        }
        if let Err(error) = kill(pid, Signal::SIGKILL) {
            log::warn!("orphan_reap: SIGKILL to pid={pid} failed: {error}");
            return false;
        }
        // SIGKILL is not synchronous: the process is dead only once the kernel has
        // reaped it, so confirm disappearance instead of trusting the signal.
        for _ in 0..10 {
            std::thread::sleep(std::time::Duration::from_millis(50));
            if kill(pid, None).is_err() {
                return true;
            }
        }
        false
    }

    fn presence(&self, pid: u32, start_token: &str) -> ProcessPresence {
        cairn_common::process_identity::process_presence(pid, start_token)
    }

    fn stop_verified(&self, pid: u32, start_token: &str) -> bool {
        use cairn_common::process_identity::{process_presence, signal_verified, SignalOutcome};
        let gone_within = |polls: u32, every: std::time::Duration| {
            (0..polls).any(|_| {
                std::thread::sleep(every);
                process_presence(pid, start_token).is_gone()
            })
        };
        for (signal, polls, every) in [
            (libc::SIGTERM, 10, std::time::Duration::from_millis(100)),
            (libc::SIGKILL, 10, std::time::Duration::from_millis(50)),
        ] {
            match signal_verified(pid, start_token, None, signal) {
                Ok(SignalOutcome::Delivered { .. }) => {
                    if gone_within(polls, every) {
                        return true;
                    }
                }
                Ok(SignalOutcome::Gone | SignalOutcome::Reused) => return true,
                Err(error) => {
                    log::warn!("orphan_reap: could not signal pid={pid}: {error}");
                    return false;
                }
            }
        }
        false
    }
}

#[cfg(not(unix))]
impl ProcessTable for OsProcessTable {
    // Windows has no equivalent seam here yet, and the runner service on Windows
    // does not orphan agents through reparenting the way a unix daemon does.
    // Reaping nothing leaves the ownership fence as the whole defense there.
    fn list(&self) -> Vec<ProcessEntry> {
        Vec::new()
    }

    fn stop(&self, pid: u32) -> bool {
        log::warn!("orphan_reap: cannot stop pid={pid} on this platform");
        false
    }
}

/// Test table over an injected process list that records what it was asked to
/// stop, so a test asserts on signalled pids without touching a real process.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub struct RecordingProcessTable {
    entries: Vec<ProcessEntry>,
    stopped: std::sync::Mutex<Vec<u32>>,
    stop_confirms: bool,
    /// The start token each listed pid's process has now.
    tokens: Vec<(u32, String)>,
}

#[cfg(any(test, feature = "test-utils"))]
impl RecordingProcessTable {
    /// A table whose stops all succeed.
    pub fn new(entries: Vec<ProcessEntry>) -> Self {
        Self {
            entries,
            stopped: std::sync::Mutex::new(Vec::new()),
            stop_confirms: true,
            tokens: Vec::new(),
        }
    }

    /// This table, whose processes have these start tokens.
    pub fn with_start_tokens(mut self, tokens: Vec<(u32, String)>) -> Self {
        self.tokens = tokens;
        self
    }

    /// A table that is asked to stop processes and cannot — a signal it has no
    /// permission to send, or a process that survives escalation.
    pub fn unable_to_stop(entries: Vec<ProcessEntry>) -> Self {
        Self {
            stop_confirms: false,
            ..Self::new(entries)
        }
    }

    /// The pids `stop` was attempted on, in order.
    pub fn stopped(&self) -> Vec<u32> {
        self.stopped.lock().unwrap().clone()
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl ProcessTable for RecordingProcessTable {
    fn list(&self) -> Vec<ProcessEntry> {
        self.entries.clone()
    }

    fn stop(&self, pid: u32) -> bool {
        self.stopped.lock().unwrap().push(pid);
        self.stop_confirms
    }

    fn presence(&self, pid: u32, start_token: &str) -> ProcessPresence {
        match self.tokens.iter().find(|(listed, _)| *listed == pid) {
            Some((_, token)) if token == start_token => ProcessPresence::Present,
            Some(_) => ProcessPresence::Reused,
            None => ProcessPresence::Gone,
        }
    }

    fn stop_verified(&self, pid: u32, start_token: &str) -> bool {
        if self.presence(pid, start_token) != ProcessPresence::Present {
            return true;
        }
        self.stop(pid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recorded(server_id: &str, pid: u32, token: &str, boot: &str) -> RecordedPoolServer {
        RecordedPoolServer {
            server_id: server_id.to_string(),
            pid: Some(pid),
            start_token: Some(token.to_string()),
            boot_id: Some(boot.to_string()),
            exited: false,
        }
    }

    /// A shared server is signalled only while its pid still names the same
    /// process (start token) on the same machine boot; a reused pid, a pid
    /// from another machine boot, and an exit already confirmed are each
    /// settled without a signal.
    #[test]
    fn a_pool_server_is_signalled_only_while_pid_and_start_token_match() {
        let table = RecordingProcessTable::new(Vec::new()).with_start_tokens(vec![
            (100, "started-at-1".to_string()),
            (200, "someone-else".to_string()),
            (300, "started-at-3".to_string()),
            (400, "started-at-4".to_string()),
        ]);
        let mut exited = recorded("codex-pool-1-3", 400, "started-at-4", "boot-a");
        exited.exited = true;
        let servers = [
            recorded("codex-pool-1-0", 100, "started-at-1", "boot-a"),
            recorded("codex-pool-1-1", 200, "started-at-2", "boot-a"),
            recorded("codex-pool-1-2", 300, "started-at-3", "boot-before-reboot"),
            exited,
        ];

        let sweep = reap_pool_servers(&table, &servers, Some("boot-a"));

        assert_eq!(sweep.signalled, ["codex-pool-1-0"]);
        assert!(sweep.unconfirmed.is_empty());
        assert_eq!(table.stopped(), [100], "only the matching process");
    }

    /// A matching server that could not be confirmed stopped is reported
    /// unconfirmed, so its row stays and it stays charged.
    #[test]
    fn a_pool_server_not_confirmed_stopped_stays_unconfirmed() {
        let table = RecordingProcessTable::unable_to_stop(Vec::new())
            .with_start_tokens(vec![(100, "started-at-1".to_string())]);
        let sweep = reap_pool_servers(
            &table,
            &[recorded("codex-pool-1-0", 100, "started-at-1", "boot-a")],
            Some("boot-a"),
        );
        assert_eq!(sweep.unconfirmed, ["codex-pool-1-0"]);
    }

    fn entries() -> Vec<ProcessEntry> {
        vec![
            (10, "/bin/claude --session-id 934d794a --print".to_string()),
            (11, "/bin/claude --resume 4fac7e94 --print".to_string()),
            (12, "/usr/bin/rg --files".to_string()),
            (13, "cairn-runner run --port 3849".to_string()),
        ]
    }

    #[test]
    fn never_selects_this_process() {
        let stale = vec!["934d794a".to_string()];
        assert!(orphans_naming_sessions(&entries(), &stale, 10).is_empty());
    }

    #[test]
    fn an_id_inside_a_longer_word_selects_nothing() {
        let entries = vec![
            (
                20,
                "/usr/bin/time -o /tmp/ws-j8/out sampler ws-j8".to_string(),
            ),
            (
                21,
                "/bin/claude --resume /work/s-j/state --print".to_string(),
            ),
            (22, "/bin/claude --session-id s-jh --print".to_string()),
            (23, "/bin/claude --print s-j".to_string()),
        ];
        assert!(orphans_naming_sessions(&entries, &["s-j".to_string()], 99).is_empty());
    }

    #[test]
    fn the_id_as_the_session_argument_selects_the_process() {
        let entries = vec![
            (30, "/bin/claude --session-id s-j --print".to_string()),
            (31, "/bin/claude --print --resume s-j".to_string()),
            (32, "/usr/bin/time -o /tmp/ws-j8/out sampler".to_string()),
        ];
        assert_eq!(
            orphans_naming_sessions(&entries, &["s-j".to_string()], 99),
            vec![(30, "s-j".to_string()), (31, "s-j".to_string())]
        );
    }

    #[test]
    fn the_sweep_reads_the_flags_the_claude_launch_writes() {
        use cairn_models::interface::session::SessionStart;
        use cairn_models::session::claude::args::{build_claude_args, ClaudeArgsConfig};
        let launch = |session_start| {
            build_claude_args(&ClaudeArgsConfig {
                mcp_config: "{}".to_string(),
                skip_permissions: false,
                model: None,
                session_start,
                effort: None,
                system_prompt_file: None,
                settings_path: None,
                bidirectional: true,
                json_schema: None,
                tool_free: false,
            })
            .join(" ")
        };
        let entries = vec![
            (
                40,
                launch(SessionStart::New {
                    session_id: "new-uuid".to_string(),
                }),
            ),
            (
                41,
                launch(SessionStart::Resume {
                    session_id: "resumed-uuid".to_string(),
                    backend_id: "resumed-uuid".to_string(),
                }),
            ),
        ];
        let ids = ["new-uuid".to_string(), "resumed-uuid".to_string()];
        assert_eq!(
            orphans_naming_sessions(&entries, &ids, 99),
            vec![(40, ids[0].clone()), (41, ids[1].clone())]
        );
    }

    #[test]
    fn an_empty_session_id_matches_nothing() {
        // A NULL-ish session id is skipped before any comparison, so it can
        // never select a process whatever the command lines hold.
        assert!(orphans_naming_sessions(&entries(), &[String::new()], 99).is_empty());
    }

    #[test]
    fn reap_stops_matching_pids_only_and_reports_their_sessions() {
        let table = RecordingProcessTable::new(entries());
        let reaped = reap_sessions(
            &table,
            &["934d794a".to_string(), "deadbeef-not-running".to_string()],
        );
        assert_eq!(table.stopped(), vec![10]);
        assert_eq!(reaped, vec!["934d794a".to_string()]);
    }

    #[test]
    fn a_process_that_could_not_be_stopped_is_never_reported_as_reaped() {
        // The forensic claim of `orphan_reaped` is that Cairn stopped the process.
        // An unstoppable one (no permission, or it survived escalation) must fall
        // back to the assumed-death reason, even though we tried.
        let table = RecordingProcessTable::unable_to_stop(entries());
        let reaped = reap_sessions(&table, &["934d794a".to_string()]);
        assert_eq!(table.stopped(), vec![10], "the stop is still attempted");
        assert!(
            reaped.is_empty(),
            "an unconfirmed stop must not be recorded as a reap: {reaped:?}"
        );
    }
}
