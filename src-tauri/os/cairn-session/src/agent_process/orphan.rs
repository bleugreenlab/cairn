use cairn_models::session::claude::args::{RESUME_FLAG, SESSION_ID_FLAG};

const SESSION_ARGUMENT_FLAGS: [&str; 2] = [SESSION_ID_FLAG, RESUME_FLAG];

pub type ProcessEntry = (u32, String);

pub trait ProcessTable: Send + Sync {
    fn list(&self) -> Vec<ProcessEntry>;

    fn stop(&self, pid: u32) -> bool;

    fn presence(&self, _pid: u32, _start_token: &str) -> ProcessPresence {
        ProcessPresence::Unverifiable
    }

    fn stop_verified(&self, _pid: u32, _start_token: &str) -> bool {
        false
    }
}

pub use cairn_common::process_identity::ProcessPresence;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedPoolServer {
    pub server_id: String,
    pub pid: Option<u32>,
    pub start_token: Option<String>,
    pub boot_id: Option<String>,
    pub exited: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PoolServerSweep {
    pub signalled: Vec<String>,
    pub unconfirmed: Vec<String>,
}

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

fn session_arguments(command: &str) -> Vec<&str> {
    let words: Vec<&str> = command.split_whitespace().collect();
    words
        .windows(2)
        .filter(|pair| SESSION_ARGUMENT_FLAGS.contains(&pair[0]))
        .map(|pair| pair[1])
        .collect()
}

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

pub struct OsProcessTable;

#[cfg(unix)]
impl ProcessTable for OsProcessTable {
    fn list(&self) -> Vec<ProcessEntry> {
        // WHY: one `ps` serves macOS and Linux with no added dependency, and
        // `pid=,command=` suppresses the header so each line is `<pid> <argv...>`.
        let output = match cairn_common::spawn::command("ps")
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
        let Some(pid) = cairn_common::process_identity::signalable_pid(pid).map(Pid::from_raw)
        else {
            log::warn!("orphan_reap: pid={pid} names no single process; not signalling it");
            return false;
        };
        // WHY: ESRCH means the process left on its own and EPERM that it was never
        // ours; neither is a stop we performed.
        if let Err(error) = kill(pid, Signal::SIGTERM) {
            log::warn!("orphan_reap: SIGTERM to pid={pid} failed: {error}");
            return false;
        }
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
        // WHY: SIGKILL is asynchronous; the process is gone only once reaped, so poll
        // for its disappearance instead of trusting the signal.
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
    // WHY: Windows does not orphan agents by reparenting and has no seam here, so
    // reaping nothing leaves the ownership fence as the whole defense.
    fn list(&self) -> Vec<ProcessEntry> {
        Vec::new()
    }

    fn stop(&self, pid: u32) -> bool {
        log::warn!("orphan_reap: cannot stop pid={pid} on this platform");
        false
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub struct RecordingProcessTable {
    entries: Vec<ProcessEntry>,
    stopped: std::sync::Mutex<Vec<u32>>,
    stop_confirms: bool,
    tokens: Vec<(u32, String)>,
}

#[cfg(any(test, feature = "test-utils"))]
impl RecordingProcessTable {
    pub fn new(entries: Vec<ProcessEntry>) -> Self {
        Self {
            entries,
            stopped: std::sync::Mutex::new(Vec::new()),
            stop_confirms: true,
            tokens: Vec::new(),
        }
    }

    pub fn with_start_tokens(mut self, tokens: Vec<(u32, String)>) -> Self {
        self.tokens = tokens;
        self
    }

    pub fn unable_to_stop(entries: Vec<ProcessEntry>) -> Self {
        Self {
            stop_confirms: false,
            ..Self::new(entries)
        }
    }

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
        let table = RecordingProcessTable::unable_to_stop(entries());
        let reaped = reap_sessions(&table, &["934d794a".to_string()]);
        assert_eq!(table.stopped(), vec![10], "the stop is still attempted");
        assert!(
            reaped.is_empty(),
            "an unconfirmed stop must not be recorded as a reap: {reaped:?}"
        );
    }
}
