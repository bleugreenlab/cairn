use super::process::ChildProcess;
use super::pty_osc::Osc133Event;
use cairn_common::executor_protocol::{ResidencyFence, ResidentProcessEvent};
use portable_pty::{Child, CommandBuilder, MasterPty, PtySize};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

pub type SharedInlineChild = Arc<Mutex<Box<dyn ChildProcess>>>;

#[derive(Debug, Default)]
pub struct CommandState {
    pub busy: bool,
    pub last_exit_code: Option<i32>,
    pub last_duration_ms: Option<u64>,
    started_at: Option<std::time::Instant>,
}

pub struct RemoteTerminalChild;

impl TerminalChild for RemoteTerminalChild {
    fn kill(&mut self) -> std::io::Result<()> {
        Ok(())
    }
    fn wait(&mut self) -> std::io::Result<()> {
        Ok(())
    }
    fn try_wait_exit(&mut self) -> Option<i32> {
        None
    }
    fn process_id(&self) -> Option<u32> {
        None
    }
}

#[derive(Clone)]
pub struct LeaseTerminalBinding {
    pub fence: ResidencyFence,
    pub process_key: String,
    pub process_generation: u64,
}

impl CommandState {
    pub fn apply(&mut self, event: Osc133Event) -> (bool, Option<i32>, Option<u64>) {
        match event {
            Osc133Event::CommandStart => {
                self.busy = true;
                self.started_at = Some(std::time::Instant::now());
                (true, None, None)
            }
            Osc133Event::CommandEnd { exit } => {
                self.busy = false;
                self.last_exit_code = Some(exit);
                let dur = self
                    .started_at
                    .take()
                    .map(|t| t.elapsed().as_millis() as u64);
                self.last_duration_ms = dur;
                (false, Some(exit), dur)
            }
        }
    }
}

pub trait TerminalChild: Send + Sync {
    fn kill(&mut self) -> std::io::Result<()>;
    fn wait(&mut self) -> std::io::Result<()>;
    fn try_wait_exit(&mut self) -> Option<i32>;
    fn process_id(&self) -> Option<u32>;
}

pub struct PortableTerminalChild {
    child: Box<dyn Child + Send + Sync>,
}

impl PortableTerminalChild {
    pub fn new(child: Box<dyn Child + Send + Sync>) -> Self {
        Self { child }
    }
}

impl TerminalChild for PortableTerminalChild {
    fn kill(&mut self) -> std::io::Result<()> {
        self.child.kill()
    }
    fn wait(&mut self) -> std::io::Result<()> {
        self.child.wait().map(|_| ())
    }
    fn try_wait_exit(&mut self) -> Option<i32> {
        match self.child.try_wait() {
            Ok(Some(status)) => Some(status.exit_code() as i32),
            _ => None,
        }
    }
    fn process_id(&self) -> Option<u32> {
        self.child.process_id()
    }
}

pub struct PtySession {
    pub master: Option<Box<dyn MasterPty + Send>>,
    pub writer: Option<Box<dyn Write + Send>>,
    pub child: Box<dyn TerminalChild>,
    pub lease: Option<LeaseTerminalBinding>,
    pub output_buffer: Option<Arc<Mutex<OutputRing>>>,
    #[allow(dead_code)]
    pub is_agent_spawned: bool,
    pub last_output_at: Option<Arc<Mutex<std::time::SystemTime>>>,
    pub command_state: Option<Arc<Mutex<CommandState>>>,
    pub output_watchers: Option<Arc<Mutex<Vec<TerminalOutputWatcher>>>>,
    pub output_log: Option<Arc<Mutex<Option<crate::execution_outputs::TerminalLog>>>>,
}

pub type LifetimeProcessHandler = Arc<dyn Fn(ResidentProcessEvent) + Send + Sync>;

pub const TERMINAL_RESTART_SETTLE: std::time::Duration = std::time::Duration::from_secs(60);

fn restart_has_settled(restarted_at: std::time::Instant, now: std::time::Instant) -> bool {
    now.duration_since(restarted_at) >= TERMINAL_RESTART_SETTLE
}

pub struct PtyState {
    pub sessions: Mutex<HashMap<String, Arc<Mutex<PtySession>>>>,
    pub inline_commands: Mutex<HashMap<String, HashMap<String, SharedInlineChild>>>,
    pub lifetime_handlers: Mutex<HashMap<(String, String), LifetimeProcessHandler>>,
    pub lifetime_subscription_installed: std::sync::atomic::AtomicBool,
    terminal_restarts: Mutex<HashMap<String, std::time::Instant>>,
    pub terminal_checkouts: super::terminal_checkout::TerminalCheckoutHolds,
}

impl Default for PtyState {
    fn default() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            inline_commands: Mutex::new(HashMap::new()),
            lifetime_handlers: Mutex::new(HashMap::new()),
            lifetime_subscription_installed: std::sync::atomic::AtomicBool::new(false),
            terminal_restarts: Mutex::new(HashMap::new()),
            terminal_checkouts: Default::default(),
        }
    }
}

impl PtyState {
    pub fn note_terminal_restart(&self, terminal_uri: &str) {
        if let Ok(mut restarts) = self.terminal_restarts.lock() {
            restarts.insert(terminal_uri.to_string(), std::time::Instant::now());
        }
    }

    pub fn terminal_restart_unsettled(&self, terminal_uri: &str) -> bool {
        self.terminal_restarts
            .lock()
            .ok()
            .and_then(|restarts| restarts.get(terminal_uri).copied())
            .is_some_and(|restarted_at| {
                !restart_has_settled(restarted_at, std::time::Instant::now())
            })
    }

    pub fn forget_terminal_restart(&self, terminal_uri: &str) {
        if let Ok(mut restarts) = self.terminal_restarts.lock() {
            restarts.remove(terminal_uri);
        }
    }

    pub fn register_inline_command(
        &self,
        run_id: String,
        command_id: String,
        child: SharedInlineChild,
    ) {
        if let Ok(mut commands) = self.inline_commands.lock() {
            commands
                .entry(run_id)
                .or_default()
                .insert(command_id, child);
        }
    }

    pub fn unregister_inline_command(&self, run_id: &str, command_id: &str) {
        if let Ok(mut commands) = self.inline_commands.lock() {
            if let Some(run_commands) = commands.get_mut(run_id) {
                run_commands.remove(command_id);
                if run_commands.is_empty() {
                    commands.remove(run_id);
                }
            }
        }
    }

    pub fn take_inline_commands(&self, run_id: &str) -> Vec<SharedInlineChild> {
        if let Ok(mut commands) = self.inline_commands.lock() {
            return commands
                .remove(run_id)
                .map(|run_commands| run_commands.into_values().collect())
                .unwrap_or_default();
        }

        Vec::new()
    }
}

pub const MAX_BUFFER_SIZE: usize = 64 * 1024;

pub const PHRASE_EXCERPT_MAX: usize = 200;

#[derive(Clone, Debug)]
pub struct TerminalOutputWatcher {
    pub subscription_id: String,
    pub job_id: String,
    pub phrase: String,
    pub carry: String,
    pub terminal_uri: String,
}

pub struct PhraseScan {
    pub matched_excerpt: Option<String>,
    pub carry: String,
}

pub fn scan_for_phrase(carry: &str, chunk: &str, phrase: &str) -> PhraseScan {
    if phrase.is_empty() {
        return PhraseScan {
            matched_excerpt: None,
            carry: String::new(),
        };
    }
    let mut combined = String::with_capacity(carry.len() + chunk.len());
    combined.push_str(carry);
    combined.push_str(chunk);
    if let Some(pos) = combined.find(phrase) {
        return PhraseScan {
            matched_excerpt: Some(excerpt_around(&combined, pos, phrase.len())),
            carry: String::new(),
        };
    }
    let keep = phrase.len().saturating_sub(1);
    PhraseScan {
        matched_excerpt: None,
        carry: tail_within_bytes(&combined, keep),
    }
}

fn tail_within_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut start = s.len() - max_bytes;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    s[start..].to_string()
}

fn excerpt_around(s: &str, pos: usize, phrase_len: usize) -> String {
    let line_start = s[..pos].rfind('\n').map(|i| i + 1).unwrap_or(0);
    let after = pos + phrase_len;
    let line_end = s[after..].find('\n').map(|i| after + i).unwrap_or(s.len());
    let cleaned = strip_ansi(&s[line_start..line_end]);
    cleaned.trim().chars().take(PHRASE_EXCERPT_MAX).collect()
}

fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            if chars.peek() == Some(&'[') {
                chars.next();
                for n in chars.by_ref() {
                    if ('\u{40}'..='\u{7e}').contains(&n) {
                        break;
                    }
                }
            }
            continue;
        }
        out.push(c);
    }
    out
}

pub fn ensure_submitted_line(content: &str) -> Cow<'_, str> {
    if content.ends_with('\n') {
        Cow::Borrowed(content)
    } else {
        Cow::Owned(format!("{content}\n"))
    }
}

pub type PtyResult<T> = Result<T, String>;

#[cfg_attr(any(test, feature = "test-utils"), mockall::automock)]
pub trait PtyFactory: Send + Sync {
    fn create_pty(&self, size: PtySize) -> PtyResult<Box<dyn PtyPair>>;
}

pub struct PtyComponents {
    pub master: Box<dyn MasterPty + Send>,
    pub writer: Box<dyn Write + Send>,
    pub child: Box<dyn Child + Send + Sync>,
    pub reader: Box<dyn Read + Send>,
}

pub trait PtyPair: Send {
    fn spawn_and_split(self: Box<Self>, cmd: CommandBuilder) -> PtyResult<PtyComponents>;
}

pub struct RealPtyFactory;

impl PtyFactory for RealPtyFactory {
    fn create_pty(&self, size: PtySize) -> PtyResult<Box<dyn PtyPair>> {
        let pty_system = portable_pty::native_pty_system();
        let pair = pty_system
            .openpty(size)
            .map_err(|e| format!("Failed to create PTY: {}", e))?;
        Ok(Box::new(RealPtyPair { pair }))
    }
}

struct RealPtyPair {
    pair: portable_pty::PtyPair,
}

impl PtyPair for RealPtyPair {
    fn spawn_and_split(self: Box<Self>, cmd: CommandBuilder) -> PtyResult<PtyComponents> {
        let pair = self.pair;
        let child = pair
            .slave
            .spawn_command(cmd)
            .map_err(|e| format!("Failed to spawn command: {}", e))?;

        let writer = pair
            .master
            .take_writer()
            .map_err(|e| format!("Failed to get writer: {}", e))?;

        let reader = pair
            .master
            .try_clone_reader()
            .map_err(|e| format!("Failed to clone reader: {}", e))?;

        Ok(PtyComponents {
            master: pair.master,
            writer,
            child,
            reader,
        })
    }
}

#[derive(Debug)]
pub struct OutputRing {
    generation: String,
    bytes: VecDeque<u8>,
    capacity: usize,
    written: u64,
    read_cursor: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewOutput {
    pub offset: usize,
    pub dropped: u64,
}

impl Default for OutputRing {
    fn default() -> Self {
        Self::with_capacity(MAX_BUFFER_SIZE)
    }
}

impl OutputRing {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            generation: uuid::Uuid::new_v4().to_string(),
            bytes: VecDeque::new(),
            capacity,
            written: 0,
            read_cursor: 0,
        }
    }

    pub fn push(&mut self, data: &[u8]) {
        self.written += data.len() as u64;
        let kept = &data[data.len().saturating_sub(self.capacity)..];
        let overflow = (self.bytes.len() + kept.len()).saturating_sub(self.capacity);
        self.bytes.drain(..overflow);
        self.bytes.extend(kept);
    }

    pub fn iter(&self) -> std::collections::vec_deque::Iter<'_, u8> {
        self.bytes.iter()
    }

    pub fn to_vec(&self) -> Vec<u8> {
        self.bytes.iter().copied().collect()
    }

    pub fn generation(&self) -> &str {
        &self.generation
    }

    pub fn written(&self) -> u64 {
        self.written
    }

    pub fn claim_new(&mut self) -> NewOutput {
        let start = self.written - self.bytes.len() as u64;
        let from = self.read_cursor.max(start);
        let claim = NewOutput {
            offset: (from - start) as usize,
            dropped: start.saturating_sub(self.read_cursor),
        };
        self.read_cursor = self.written;
        claim
    }
}

pub fn get_default_shell() -> String {
    cairn_common::toolchain_path::default_shell()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restart_settles_only_after_the_window_it_is_given() {
        let restarted = std::time::Instant::now();
        assert!(!restart_has_settled(
            restarted,
            restarted + TERMINAL_RESTART_SETTLE - std::time::Duration::from_secs(1)
        ));
        assert!(restart_has_settled(
            restarted,
            restarted + TERMINAL_RESTART_SETTLE
        ));
    }

    #[test]
    fn the_restart_ledger_answers_per_terminal_and_forgets_on_request() {
        let state = PtyState::default();
        let terminal = "cairn://p/cairn/1/1/builder/terminal/tests";
        let sibling = "cairn://p/cairn/1/1/builder/terminal/dev";

        assert!(!state.terminal_restart_unsettled(terminal));
        state.note_terminal_restart(terminal);
        assert!(state.terminal_restart_unsettled(terminal));
        assert!(!state.terminal_restart_unsettled(sibling));

        state.forget_terminal_restart(terminal);
        assert!(!state.terminal_restart_unsettled(terminal));
    }

    #[test]
    fn ensure_submitted_line_appends_missing_newline() {
        assert_eq!(ensure_submitted_line("rs"), "rs\n");
    }

    #[test]
    fn ensure_submitted_line_keeps_existing_newline() {
        let content = "rs\n";
        assert_eq!(ensure_submitted_line(content), content);
    }

    #[test]
    fn ensure_submitted_line_submits_empty_line() {
        assert_eq!(ensure_submitted_line(""), "\n");
    }

    #[test]
    fn ensure_submitted_line_appends_after_multiline_content() {
        assert_eq!(
            ensure_submitted_line("echo one\necho two"),
            "echo one\necho two\n"
        );
    }

    #[test]
    fn output_ring_keeps_the_last_capacity_bytes_and_counts_them_all() {
        let mut ring = OutputRing::with_capacity(5);
        ring.push(b"12345");
        ring.push(b"A");
        assert_eq!(ring.to_vec(), b"2345A");
        ring.push(b"1234567890");
        assert_eq!(ring.to_vec(), b"67890");
        assert_eq!(ring.written(), 16);
    }

    #[test]
    fn output_ring_claims_from_the_cursor_and_clamps_a_cursor_behind_it() {
        let mut ring = OutputRing::with_capacity(5);
        ring.push(b"abc");
        assert_eq!(
            ring.claim_new(),
            NewOutput {
                offset: 0,
                dropped: 0
            }
        );
        ring.push(b"de");
        assert_eq!(
            ring.claim_new(),
            NewOutput {
                offset: 3,
                dropped: 0
            }
        );
        assert_eq!(
            ring.claim_new(),
            NewOutput {
                offset: 5,
                dropped: 0
            }
        );
        ring.push(b"fghijkl");
        assert_eq!(
            ring.claim_new(),
            NewOutput {
                offset: 0,
                dropped: 2
            }
        );
        assert_eq!(ring.to_vec(), b"hijkl");
    }

    #[cfg(unix)]
    #[test]
    fn portable_terminal_child_reports_exit_code() {
        let pair = RealPtyFactory
            .create_pty(PtySize {
                rows: 24,
                cols: 80,
                pixel_width: 0,
                pixel_height: 0,
            })
            .unwrap();
        let mut cmd = CommandBuilder::new("/bin/sh");
        cmd.arg("-c");
        cmd.arg("exit 7");
        let components = pair.spawn_and_split(cmd).unwrap();
        let mut tc = PortableTerminalChild::new(components.child);
        assert!(tc.process_id().is_some());
        tc.wait().unwrap();
        assert_eq!(tc.try_wait_exit(), Some(7));
    }

    #[test]
    fn command_state_start_sets_busy_no_exit() {
        let mut state = CommandState::default();
        let (busy, exit, dur) = state.apply(Osc133Event::CommandStart);
        assert!(busy);
        assert_eq!(exit, None);
        assert_eq!(dur, None);
        assert!(state.busy);
    }

    #[test]
    fn command_state_end_clears_busy_and_records_exit_and_duration() {
        let mut state = CommandState::default();
        state.apply(Osc133Event::CommandStart);
        let (busy, exit, dur) = state.apply(Osc133Event::CommandEnd { exit: 3 });
        assert!(!busy);
        assert_eq!(exit, Some(3));
        assert!(dur.is_some());
        assert!(!state.busy);
        assert_eq!(state.last_exit_code, Some(3));
        assert_eq!(state.last_duration_ms, dur);
    }

    #[test]
    fn command_state_end_without_start_has_no_duration() {
        let mut state = CommandState::default();
        let (busy, exit, dur) = state.apply(Osc133Event::CommandEnd { exit: 0 });
        assert!(!busy);
        assert_eq!(exit, Some(0));
        assert_eq!(dur, None);
        assert_eq!(state.last_duration_ms, None);
    }

    #[test]
    fn scan_for_phrase_matches_within_chunk() {
        let scan = scan_for_phrase("", "build finished: ready to serve\n", "ready");
        assert_eq!(
            scan.matched_excerpt.as_deref(),
            Some("build finished: ready to serve")
        );
        assert!(scan.carry.is_empty(), "a match clears the carry");
    }

    #[test]
    fn scan_for_phrase_no_match_keeps_carry_shorter_than_phrase() {
        let phrase = "ready";
        let scan = scan_for_phrase("", "server is rea", phrase);
        assert!(scan.matched_excerpt.is_none());
        assert!(!scan.carry.is_empty());
        assert!(scan.carry.len() < phrase.len());
    }

    #[test]
    fn scan_for_phrase_matches_across_chunk_boundary() {
        let phrase = "ready";
        let first = scan_for_phrase("", "server is rea", phrase);
        assert!(first.matched_excerpt.is_none());
        let second = scan_for_phrase(&first.carry, "dy now\n", phrase);
        let excerpt = second
            .matched_excerpt
            .expect("phrase split across two chunks must still match");
        assert!(excerpt.contains("ready"));
    }

    #[test]
    fn scan_for_phrase_strips_ansi_from_excerpt() {
        let chunk = "\u{1b}[32mcompile ready\u{1b}[0m\n";
        let scan = scan_for_phrase("", chunk, "ready");
        let excerpt = scan.matched_excerpt.expect("should match");
        assert_eq!(excerpt, "compile ready");
        assert!(!excerpt.contains('\u{1b}'), "escape bytes must be stripped");
    }

    #[test]
    fn scan_for_phrase_excerpt_is_single_line_and_capped() {
        let mut chunk = String::from("noise before\n");
        chunk.push_str(&"x".repeat(500));
        chunk.push_str(" ready ");
        chunk.push_str(&"y".repeat(500));
        chunk.push('\n');
        chunk.push_str("noise after\n");
        let scan = scan_for_phrase("", &chunk, "ready");
        let excerpt = scan.matched_excerpt.expect("should match");
        assert!(excerpt.chars().count() <= PHRASE_EXCERPT_MAX);
        assert!(!excerpt.contains("noise before"));
        assert!(!excerpt.contains("noise after"));
    }

    #[test]
    fn scan_for_phrase_empty_phrase_never_matches() {
        let scan = scan_for_phrase("", "anything at all\n", "");
        assert!(scan.matched_excerpt.is_none());
        assert!(scan.carry.is_empty());
    }
}
