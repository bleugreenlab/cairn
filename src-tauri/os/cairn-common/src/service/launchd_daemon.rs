//! The resident executor's macOS registration for an account with no login
//! session: a system-domain LaunchDaemon, `computer.cairn.exec.<account>`, that
//! launchd runs as that account while the executor is installed.
//!
//! A LaunchAgent lives in the account's GUI domain (`gui/<uid>`), which exists
//! only while the account has a login session. A dedicated publisher account
//! that never logs in has none, so `launchctl bootstrap gui/<uid>` refuses with
//! `125: Domain does not support specified action`. The system domain is always
//! there, and only root can register a job in it. The division of labour is
//! therefore the Windows executor task's ([`super::windows_task`]):
//!
//! - **An administrator registers the daemon, once per machine.**
//!   `sudo scripts/setup-self-hosted-runner-macos.sh --executor-daemon-user
//!   <account>` renders [`EXECUTOR_DAEMON_TEMPLATE`] from the operator's
//!   checkout, installs it as `root:wheel` 0644 under
//!   `/Library/LaunchDaemons`, and bootstraps it into `system`. Root never
//!   installs a plist the installed `cairn-exec` rendered: that binary sits
//!   where the account, and every agent batch it runs, can write.
//! - **The account operates it, and never registers or removes it.** Every
//!   verb here runs as the account and none writes to the system domain.
//!   `service install` confirms the registration field by field and starts the
//!   job; `service uninstall`, a stop, and the self-uninstall a revocation
//!   directs stop it and leave the registration for the setup script to remove.
//!
//! What starts and stops the job is the [`EXECUTOR_INSTALLED_MARKER`] beside
//! the executor's configuration, the file that gates the Windows supervisor
//! too. The plist's `KeepAlive` is `{PathState: {<marker>: true}}` with no
//! `RunAtLoad`, so launchd runs the job exactly while the marker exists:
//! `service install` writes it, a stop or uninstall removes it, and a
//! self-uninstall removes the home it lives in. A registration made before
//! enrolment therefore starts nothing until the ceremony installs the
//! executor, and a revoked executor stays down through reboots without root.
//! `KeepAlive = true` would respawn a revoked executor forever, and
//! `SuccessfulExit` implies `RunAtLoad`.
//!
//! The program launchd runs is the account's own binary, which the account can
//! rewrite. That is safe only because `UserName`, `GroupName` and `InitGroups`
//! make launchd drop to the account before it execs: the program runs with the
//! rights the account already has, and nothing in the plist runs as root.
//!
//! Everything here except the real [`DaemonHost`] is pure and compiled on every
//! platform, so the sequencing is tested on the lanes that have no macOS.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Map, Value};

use super::windows_task::EXECUTOR_INSTALLED_MARKER;
use super::{fill_placeholders, parse_launchctl_print, xml_escape, EXECUTOR_LABEL};

/// The daemon, as the setup script registers it. `@NAME@` placeholders are
/// filled by [`executor_daemon_plist`] here and by the script's own
/// substitution there. `ThrottleInterval`, `ExitTimeOut` and `NumberOfFiles`
/// are literal, so there is one place they are written; the executor's tests
/// pin them to its supervision constants.
pub const EXECUTOR_DAEMON_TEMPLATE: &str = include_str!("executor-daemon.plist");

/// The placeholders [`EXECUTOR_DAEMON_TEMPLATE`] carries.
pub const EXECUTOR_DAEMON_PLACEHOLDERS: [&str; 10] = [
    "LABEL",
    "USER",
    "GROUP",
    "HOME",
    "TMPDIR",
    "EXECUTABLE",
    "CONFIG",
    "MARKER",
    "OUT_LOG",
    "ERR_LOG",
];

/// Where launchd reads system-domain daemons from.
pub const LAUNCH_DAEMONS_DIR: &str = "/Library/LaunchDaemons";

/// The script, in a Cairn checkout, that registers and removes the daemon.
pub const SETUP_SCRIPT: &str = "scripts/setup-self-hosted-runner-macos.sh";

const LOG_PREFIX: &str = "exec";

/// The daemon's label for `account`: one per account, because a host holds at
/// most one executor per account, and independent of the executor's id, so a
/// re-enrolment under a new id finds the same registration. Every byte outside
/// `[A-Za-z0-9._-]` becomes `_`, as the script's `tr` does.
pub fn daemon_label(account: &str) -> String {
    let mut label = format!("{EXECUTOR_LABEL}.");
    label.extend(account.bytes().map(|byte| {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-') {
            char::from(byte)
        } else {
            '_'
        }
    }));
    label
}

/// The registration file for `label`.
pub fn daemon_plist_path(label: &str) -> PathBuf {
    Path::new(LAUNCH_DAEMONS_DIR).join(format!("{label}.plist"))
}

/// Where the daemon's stdout and stderr go: `~/Library/Logs/<label>/`, outside
/// the Cairn home, so a self-uninstall never deletes a file launchd holds open,
/// and the root step can create them before the home exists.
pub fn daemon_log_dir(home: &Path, label: &str) -> PathBuf {
    home.join("Library").join("Logs").join(label)
}

/// The account a daemon runs as, as the password database and `confstr`
/// describe it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonAccount {
    pub name: String,
    /// Its primary group's name (`staff` for an ordinary local account).
    pub group: String,
    /// Its home from the password database, not `$HOME`.
    pub home: PathBuf,
    /// Its `DARWIN_USER_TEMP_DIR`, verbatim. A daemon inherits no `TMPDIR`, and
    /// without one every tool falls back to the shared `/tmp`.
    pub temp_dir: String,
}

/// The executor's daemon, as one machine's registration names it.
#[derive(Debug, Clone)]
pub struct ExecutorDaemon<'a> {
    pub account: &'a DaemonAccount,
    pub executable: &'a Path,
    pub config: &'a Path,
}

impl ExecutorDaemon<'_> {
    pub fn label(&self) -> String {
        daemon_label(&self.account.name)
    }

    pub fn plist_path(&self) -> PathBuf {
        daemon_plist_path(&self.label())
    }

    /// `system/<label>`.
    pub fn target(&self) -> String {
        format!("system/{}", self.label())
    }

    /// The file whose presence keeps the job running.
    pub fn marker(&self) -> PathBuf {
        self.config.with_file_name(EXECUTOR_INSTALLED_MARKER)
    }

    pub fn log_dir(&self) -> PathBuf {
        daemon_log_dir(&self.account.home, &self.label())
    }

    /// The log one of the daemon's streams (`out`, `err`) goes to.
    pub fn log_file(&self, stream: &str) -> PathBuf {
        super::service_log_file(&self.log_dir(), LOG_PREFIX, stream)
    }
}

/// The plist for `daemon`, byte for byte what the setup script installs for
/// the same account and paths. Line endings are LF whatever the checkout gave
/// the template.
pub fn executor_daemon_plist(daemon: &ExecutorDaemon<'_>) -> String {
    let path = |path: &Path| xml_escape(&path.display().to_string());
    fill_placeholders(
        &EXECUTOR_DAEMON_TEMPLATE.replace("\r\n", "\n"),
        &[
            ("LABEL", xml_escape(&daemon.label())),
            ("USER", xml_escape(&daemon.account.name)),
            ("GROUP", xml_escape(&daemon.account.group)),
            ("HOME", path(&daemon.account.home)),
            ("TMPDIR", xml_escape(&daemon.account.temp_dir)),
            ("EXECUTABLE", path(daemon.executable)),
            ("CONFIG", path(daemon.config)),
            ("MARKER", path(&daemon.marker())),
            ("OUT_LOG", path(&daemon.log_file("out"))),
            ("ERR_LOG", path(&daemon.log_file("err"))),
        ],
    )
}

/// An XML property list as `plutil -convert json` renders it: dictionaries as
/// objects, `<true/>` and `<false/>` as booleans, integers and reals as
/// numbers, and strings, dates and data as strings. So a rendered template and
/// an installed plist, whatever encoding it was saved in, compare as values.
pub fn plist_to_json(xml: &str) -> Result<Value, String> {
    use quick_xml::events::Event;

    enum Frame {
        Dict(Map<String, Value>, Option<String>),
        Array(Vec<Value>),
    }

    fn attach(stack: &mut [Frame], root: &mut Option<Value>, value: Value) -> Result<(), String> {
        match stack.last_mut() {
            None if root.is_none() => *root = Some(value),
            None => return Err("it holds more than one top-level value".into()),
            Some(Frame::Array(items)) => items.push(value),
            Some(Frame::Dict(map, key)) => {
                let key = key
                    .take()
                    .ok_or_else(|| "a dict holds a value with no key".to_string())?;
                map.insert(key, value);
            }
        }
        Ok(())
    }

    fn scalar(tag: &str, text: &str) -> Result<Value, String> {
        match tag {
            "string" | "date" | "data" => Ok(Value::String(text.to_string())),
            "integer" => text
                .trim()
                .parse::<i64>()
                .map(Value::from)
                .map_err(|error| format!("<integer>{text}</integer>: {error}")),
            "real" => text
                .trim()
                .parse::<f64>()
                .map(Value::from)
                .map_err(|error| format!("<real>{text}</real>: {error}")),
            other => Err(format!("unknown element <{other}>")),
        }
    }

    let error = |error: &dyn std::fmt::Display| format!("parse the plist: {error}");
    let name = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut stack: Vec<Frame> = Vec::new();
    // The scalar element being read, and its text so far.
    let mut open: Option<(String, String)> = None;
    let mut root: Option<Value> = None;
    loop {
        match reader.read_event().map_err(|e| error(&e))? {
            Event::Start(start) => match name(start.local_name().as_ref()).as_str() {
                "plist" => {}
                "dict" => stack.push(Frame::Dict(Map::new(), None)),
                "array" => stack.push(Frame::Array(Vec::new())),
                other => open = Some((other.to_string(), String::new())),
            },
            Event::Empty(empty) => {
                let value = match name(empty.local_name().as_ref()).as_str() {
                    "plist" => continue,
                    "true" => Value::Bool(true),
                    "false" => Value::Bool(false),
                    "dict" => Value::Object(Map::new()),
                    "array" => Value::Array(Vec::new()),
                    "key" => match stack.last_mut() {
                        Some(Frame::Dict(_, key)) => {
                            *key = Some(String::new());
                            continue;
                        }
                        _ => return Err(error(&"a key outside a dict")),
                    },
                    other => scalar(other, "").map_err(|e| error(&e))?,
                };
                attach(&mut stack, &mut root, value).map_err(|e| error(&e))?;
            }
            Event::End(end) => match name(end.local_name().as_ref()).as_str() {
                "plist" => {}
                "dict" | "array" => {
                    let value = match stack.pop() {
                        Some(Frame::Dict(map, _)) => Value::Object(map),
                        Some(Frame::Array(items)) => Value::Array(items),
                        None => return Err(error(&"a closing tag with nothing open")),
                    };
                    attach(&mut stack, &mut root, value).map_err(|e| error(&e))?;
                }
                _ => {
                    let (tag, text) = open
                        .take()
                        .ok_or_else(|| error(&"a closing tag with nothing open"))?;
                    if tag == "key" {
                        match stack.last_mut() {
                            Some(Frame::Dict(_, key)) => *key = Some(text),
                            _ => return Err(error(&"a key outside a dict")),
                        }
                    } else {
                        let value = scalar(&tag, &text).map_err(|e| error(&e))?;
                        attach(&mut stack, &mut root, value).map_err(|e| error(&e))?;
                    }
                }
            },
            Event::Text(text) => {
                if let Some((_, buffer)) = open.as_mut() {
                    buffer.push_str(&text.decode().map_err(|e| error(&e))?);
                }
            }
            Event::CData(data) => {
                if let Some((_, buffer)) = open.as_mut() {
                    buffer.push_str(&data.decode().map_err(|e| error(&e))?);
                }
            }
            Event::GeneralRef(reference) => {
                let resolved = match reference.resolve_char_ref().map_err(|e| error(&e))? {
                    Some(ch) => ch.to_string(),
                    None => {
                        let entity = reference.decode().map_err(|e| error(&e))?;
                        quick_xml::escape::resolve_predefined_entity(&entity)
                            .ok_or_else(|| error(&format!("unknown entity &{entity};")))?
                            .to_string()
                    }
                };
                if let Some((_, buffer)) = open.as_mut() {
                    buffer.push_str(&resolved);
                }
            }
            Event::Eof => break,
            _ => {}
        }
    }
    root.ok_or_else(|| error(&"it holds no value"))
}

/// A top-level key of the registered plist that differs from what this
/// executor needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonMismatch {
    pub field: String,
    pub expected: Option<String>,
    pub found: Option<String>,
}

impl std::fmt::Display for DaemonMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let shown = |value: &Option<String>| match value {
            Some(value) => format!("`{value}`"),
            None => "(absent)".to_string(),
        };
        write!(
            f,
            "{} is {}, expected {}",
            self.field,
            shown(&self.found),
            shown(&self.expected)
        )
    }
}

/// Compare the registered plist with the one this executor needs, both as
/// [`plist_to_json`] reads them, key by key. A key the template does not carry
/// is a mismatch too: a `RunAtLoad` or a second `Program` is a different job.
pub fn verify_executor_daemon(expected: &Value, installed: &Value) -> Vec<DaemonMismatch> {
    fn shown(value: &Value) -> String {
        match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        }
    }
    let (Some(expected), Some(installed)) = (expected.as_object(), installed.as_object()) else {
        return vec![DaemonMismatch {
            field: "the plist".into(),
            expected: Some(shown(expected)),
            found: Some(shown(installed)),
        }];
    };
    let mut mismatches: Vec<DaemonMismatch> = expected
        .iter()
        .filter(|(key, value)| installed.get(*key) != Some(*value))
        .map(|(key, value)| DaemonMismatch {
            field: key.clone(),
            expected: Some(shown(value)),
            found: installed.get(key).map(shown),
        })
        .collect();
    mismatches.extend(
        installed
            .iter()
            .filter(|(key, _)| !expected.contains_key(*key))
            .map(|(key, value)| DaemonMismatch {
                field: key.clone(),
                expected: None,
                found: Some(shown(value)),
            }),
    );
    mismatches
}

fn shell_quoted(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "'\\''"))
}

/// The setup script's path arguments this executor needs: none when it lives
/// where enrolment installs by default under the account's home
/// (`~/.local/bin/cairn-exec`, `~/.cairn-exec/executor.json`), and
/// `--executor-binary`/`--executor-config` for whichever it overrides.
pub fn daemon_setup_overrides(daemon: &ExecutorDaemon<'_>) -> Vec<String> {
    let home = &daemon.account.home;
    let mut overrides = Vec::new();
    if daemon.executable != home.join(".local/bin/cairn-exec") {
        overrides.push(format!(
            "--executor-binary {}",
            shell_quoted(daemon.executable)
        ));
    }
    if daemon.config != home.join(".cairn-exec/executor.json") {
        overrides.push(format!("--executor-config {}", shell_quoted(daemon.config)));
    }
    overrides
}

/// The one command that registers the daemon correctly, with what to do after.
pub fn daemon_setup_remedy(account: &str, overrides: &[String]) -> String {
    let mut command = format!("sudo {SETUP_SCRIPT} --executor-daemon-user {account}");
    for argument in overrides {
        command.push(' ');
        command.push_str(argument);
    }
    format!(
        "as an administrator on this Mac, in a Cairn checkout, run `{command}`, then enroll the \
         machine again"
    )
}

/// The root command that removes the registration a stop or uninstall leaves.
pub fn daemon_removal_command(account: &str) -> String {
    format!("sudo {SETUP_SCRIPT} --remove-executor-daemon-user {account}")
}

/// How the executor's macOS autostart is registered on this machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Registration {
    /// This account's LaunchDaemon is installed: a deliberate root act, which
    /// wins even when the account also has a login session.
    Daemon,
    /// No daemon, and the account has a GUI domain: the per-user LaunchAgent.
    Agent,
    /// Neither: `install` refuses before any bootstrap and names the root step.
    Unavailable,
}

/// Which registration a spec gets. Only the executor may use a daemon; the
/// runner is always a LaunchAgent.
pub fn launchd_registration(
    autostart: &super::MacosAutostart,
    daemon_plist_present: bool,
    gui_domain_exists: bool,
) -> Registration {
    match autostart {
        super::MacosAutostart::LaunchAgent => Registration::Agent,
        super::MacosAutostart::AgentOrDaemon { .. } if daemon_plist_present => Registration::Daemon,
        super::MacosAutostart::AgentOrDaemon { .. } if gui_domain_exists => Registration::Agent,
        super::MacosAutostart::AgentOrDaemon { .. } => Registration::Unavailable,
    }
}

/// The refusal for an executor with neither registration available.
pub fn unavailable_refusal(daemon: &ExecutorDaemon<'_>) -> String {
    format!(
        "{account} has no launchd GUI domain (it has no login session), so the executor cannot run \
         as a LaunchAgent, and no LaunchDaemon is registered for it at {path}. Registering one needs \
         root once per machine: {remedy}",
        account = daemon.account.name,
        path = daemon.plist_path().display(),
        remedy = daemon_setup_remedy(&daemon.account.name, &daemon_setup_overrides(daemon)),
    )
}

/// Where the daemon's registration and process are kept. The real host is
/// launchd and `plutil` on macOS; tests fake it. There is deliberately no
/// `bootout` or `bootstrap`: the account may not change the system domain,
/// and nothing here tries.
pub trait DaemonHost {
    /// The plist at `path` as `plutil -convert json` reads it; `None` when
    /// there is no file.
    fn read_plist(&self, path: &Path) -> Result<Option<Value>, String>;
    /// `launchctl print <target>`: its output while the job is loaded,
    /// `Ok(None)` when launchd answers that it has no such job, and an error
    /// when it could not be asked. Only the second is evidence of absence.
    fn print(&self, target: &str) -> Result<Option<String>, String>;
    /// Send SIGTERM to `pid`, a process of this account. A process already
    /// gone is not an error.
    fn terminate(&self, pid: u32) -> Result<(), String>;
    /// Boot this account's LaunchAgent `label` out of its GUI domain and
    /// remove its plist, so two generations never run. Whether there was one.
    fn evict_agent(&self, label: &str) -> Result<bool, String>;
    fn sleep(&self, duration: Duration);
}

/// How long a lifecycle verb waits for launchd to start or stop the job. A
/// stop is bounded by the executor's own 15-second exit and launchd's 5-second
/// throttle on a respawn, so the default covers both with room.
#[derive(Debug, Clone, Copy)]
pub struct DaemonWait {
    pub poll: Duration,
    pub timeout: Duration,
}

impl Default for DaemonWait {
    fn default() -> Self {
        Self {
            poll: Duration::from_millis(250),
            timeout: Duration::from_secs(45),
        }
    }
}

impl DaemonWait {
    fn polls(self) -> u128 {
        self.timeout.as_millis() / self.poll.as_millis().max(1)
    }
}

/// What the registered plist differs from this executor's by, read through
/// `host`. Empty when it matches. A plist that cannot be read is one entry.
pub fn drift(daemon: &ExecutorDaemon<'_>, host: &dyn DaemonHost) -> Vec<String> {
    let path = daemon.plist_path();
    let installed = match host.read_plist(&path) {
        Ok(Some(installed)) => installed,
        Ok(None) => return vec![format!("{} is not there", path.display())],
        Err(error) => return vec![error],
    };
    match plist_to_json(&executor_daemon_plist(daemon)) {
        Ok(expected) => verify_executor_daemon(&expected, &installed)
            .iter()
            .map(ToString::to_string)
            .collect(),
        Err(error) => vec![error],
    }
}

fn write_marker(marker: &Path) -> Result<(), String> {
    std::fs::write(marker, b"installed by cairn-exec service install\n").map_err(|error| {
        format!(
            "mark the executor installed at {}: {error}",
            marker.display()
        )
    })
}

fn remove_marker(marker: &Path) -> Result<(), String> {
    match std::fs::remove_file(marker) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!(
            "withdraw the installed marker {}: {error}",
            marker.display()
        )),
    }
}

/// Confirm the registered daemon is the one this executor needs and is loaded,
/// then start it by writing its marker. A process already running is a
/// previous generation: it gets SIGTERM, and launchd starts the new one as
/// soon as it exits, because the marker still stands. Returns once launchd
/// reports a new process running. `restart` is the same act.
pub fn install(
    daemon: &ExecutorDaemon<'_>,
    host: &dyn DaemonHost,
    wait: DaemonWait,
) -> Result<(), String> {
    let path = daemon.plist_path();
    let target = daemon.target();
    let remedy = daemon_setup_remedy(&daemon.account.name, &daemon_setup_overrides(daemon));

    let Some(installed) = host.read_plist(&path)? else {
        return Err(format!(
            "the LaunchDaemon {} is not there. Registering it needs root once per machine: {remedy}",
            path.display()
        ));
    };
    let expected = plist_to_json(&executor_daemon_plist(daemon))?;
    let mismatches = verify_executor_daemon(&expected, &installed);
    if !mismatches.is_empty() {
        let listed = mismatches
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        return Err(format!(
            "the LaunchDaemon {} is not the one this executor runs: {listed}. To register it again, \
             {remedy}",
            path.display()
        ));
    }
    let Some(before) = host.print(&target)? else {
        return Err(format!(
            "the LaunchDaemon {} is installed but not loaded (launchctl print {target} finds \
             nothing). To load it, {remedy}",
            path.display()
        ));
    };
    host.evict_agent(EXECUTOR_LABEL)?;

    let marker = daemon.marker();
    let marker_was_present = marker.exists();
    write_marker(&marker)?;
    let before = parse_launchctl_print(&before);
    let previous = before.pid.filter(|_| before.running);
    let Err(error) = start(daemon, host, wait, previous) else {
        return Ok(());
    };
    // A start that created the marker and failed takes it back, so launchd
    // cannot start or retry an executor this install reported as failed. A
    // marker that already stood is a restart's, and stays.
    if marker_was_present {
        return Err(error);
    }
    let mut undone = Vec::new();
    if let Err(removal) = remove_marker(&marker) {
        undone.push(removal);
    }
    match running_pid(daemon, host) {
        Ok(Some(pid)) if Some(pid) != previous => {
            if let Err(signal) = host.terminate(pid) {
                undone.push(signal);
            }
        }
        Ok(_) => {}
        Err(query) => undone.push(query),
    }
    if undone.is_empty() {
        return Err(error);
    }
    Err(format!(
        "{error}. Taking the start back also failed ({}), so launchd may still start this \
         executor: run `cairn-exec service uninstall --config {}`, or remove {} and stop the \
         process by hand",
        undone.join("; "),
        daemon.config.display(),
        marker.display()
    ))
}

/// The pid launchd reports running, `None` when it reports the job idle or
/// absent, and an error when it could not be asked.
fn running_pid(daemon: &ExecutorDaemon<'_>, host: &dyn DaemonHost) -> Result<Option<u32>, String> {
    Ok(host
        .print(&daemon.target())?
        .map(|printed| parse_launchctl_print(&printed))
        .and_then(|runtime| runtime.pid.filter(|_| runtime.running)))
}

/// With the marker written: replace `previous`, if one runs, and wait for
/// launchd to report a new process.
fn start(
    daemon: &ExecutorDaemon<'_>,
    host: &dyn DaemonHost,
    wait: DaemonWait,
    previous: Option<u32>,
) -> Result<(), String> {
    let label = daemon.label();
    let target = daemon.target();
    if let Some(pid) = previous {
        host.terminate(pid)?;
    }
    for _ in 0..=wait.polls() {
        let Some(now) = host.print(&target)? else {
            return Err(format!(
                "the LaunchDaemon {label} was unloaded while it was starting"
            ));
        };
        let now = parse_launchctl_print(&now);
        if now.running && now.pid.is_some() && now.pid != previous {
            return Ok(());
        }
        host.sleep(wait.poll);
    }
    Err(format!(
        "launchd did not report the LaunchDaemon {label} running within {}s of its marker {}; \
         the executor's reason is in {}",
        wait.timeout.as_secs(),
        daemon.marker().display(),
        daemon.log_file("err").display()
    ))
}

/// Stop the executor from outside it (`service uninstall`, or a stop): remove
/// its marker so launchd starts nothing, evict any LaunchAgent, SIGTERM the
/// running process, and wait until launchd reports it gone. The registration
/// stays (see the module docs); what is returned is the root command that
/// removes it, for the caller to report.
pub fn withdraw(
    daemon: &ExecutorDaemon<'_>,
    host: &dyn DaemonHost,
    wait: DaemonWait,
) -> Result<String, String> {
    let label = daemon.label();
    let mut errors = Vec::new();
    if let Err(error) = remove_marker(&daemon.marker()) {
        errors.push(error);
    }
    if let Err(error) = host.evict_agent(EXECUTOR_LABEL) {
        errors.push(error);
    }
    // A failed launchd query is never read as a stopped process: only launchd
    // answering that the job is idle or absent proves the stop.
    if errors.is_empty() {
        match running_pid(daemon, host) {
            Ok(None) => {}
            Err(query) => errors.push(format!(
                "whether the LaunchDaemon {label} still runs is unknown: {query}"
            )),
            Ok(Some(pid)) => match host.terminate(pid) {
                Ok(()) => {
                    let mut polls = 0;
                    loop {
                        match running_pid(daemon, host) {
                            Ok(None) => break,
                            Err(query) => {
                                errors.push(format!(
                                    "whether the LaunchDaemon {label} stopped after SIGTERM to pid \
                                     {pid} is unknown: {query}"
                                ));
                                break;
                            }
                            Ok(Some(pid)) if polls == wait.polls() => {
                                errors.push(format!(
                                    "the LaunchDaemon {label} still runs pid {pid} {}s after SIGTERM",
                                    wait.timeout.as_secs()
                                ));
                                break;
                            }
                            Ok(Some(_)) => {
                                host.sleep(wait.poll);
                                polls += 1;
                            }
                        }
                    }
                }
                Err(error) => errors.push(error),
            },
        }
    }
    if errors.is_empty() {
        Ok(daemon_removal_command(&daemon.account.name))
    } else {
        Err(errors.join("; "))
    }
}

/// The registration's part of the self-uninstall a revoked credential directs,
/// run inside the daemon that is about to exit 0. The marker goes, so launchd
/// never starts the job again, through reboots and with the binary deleted;
/// the process is not signalled, because it is the caller. The registration
/// stays, and the root command that removes it is logged.
pub fn unregister_from_within(
    daemon: &ExecutorDaemon<'_>,
    host: &dyn DaemonHost,
) -> Result<(), String> {
    remove_marker(&daemon.marker())?;
    host.evict_agent(EXECUTOR_LABEL)?;
    tracing::warn!(
        plist = %daemon.plist_path().display(),
        "this executor's LaunchDaemon stays registered and will start nothing; remove it as an \
         administrator with `{}`",
        daemon_removal_command(&daemon.account.name)
    );
    Ok(())
}

#[cfg(test)]
mod tests;
