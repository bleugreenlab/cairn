// WHY: No cairn-exec path deletes the task: the non-administrator account could never register it
// again. Do not add a delete to make a stop stick; the installed marker and the binary's absence
// are what make it stick.

use std::path::Path;
use std::time::{Duration, Instant};

use serde::Deserialize;

use super::{fill_placeholders, xml_escape, ServiceRuntime, TerminatedProcess};

// WHY: Measured on bgsrv-win, `D:P(A;;FA;;;BA)(A;;FA;;;SY)(A;;FRFXSD;;;<SID>)` lets the executor
// account query, export, start, end and delete the task but not change or disable it, while
// Administrators and SYSTEM keep full control.
pub const EXECUTOR_TASK_TEMPLATE: &str = include_str!("executor-task.xml");

pub const EXECUTOR_TASK_PLACEHOLDERS: [&str; 4] =
    ["USER_SID", "EXECUTABLE", "CONFIG", "WORKING_DIRECTORY"];

pub const TASK_STATE_DISABLED: u32 = 1;
pub const TASK_STATE_READY: u32 = 3;
pub const TASK_STATE_RUNNING: u32 = 4;

pub const SCHED_S_TASK_RUNNING: u32 = 0x0004_1301;
pub const SCHED_S_TASK_HAS_NOT_RUN: u32 = 0x0004_1303;
pub const SCHED_S_TASK_TERMINATED: u32 = 0x0004_1306;
pub const TICK_IGNORED_WHILE_RUNNING: u32 = 0x8007_10E0;
pub const ERROR_LOGON_FAILURE: u32 = 0x8007_052E;
pub const ACTION_FILE_NOT_FOUND: u32 = 0x8007_0002;
pub const ACTION_PATH_NOT_FOUND: u32 = 0x8007_0003;

pub const EXECUTOR_INSTALLED_MARKER: &str = "exec.installed";

pub fn executor_installed(config: &Path) -> bool {
    config
        .parent()
        .is_some_and(|home| home.join(EXECUTOR_INSTALLED_MARKER).is_file())
}

pub fn executor_may_start(config: &Path) -> bool {
    config.is_file() && executor_installed(config)
}

pub const ERROR_LOGON_TYPE_NOT_GRANTED: u32 = 0x8007_0569;
pub const E_ACCESSDENIED: u32 = 0x8007_0005;

// WHY: The working directory is the binary's own directory, never the home: Windows refuses to
// delete a directory any process holds as its current directory. The template is normalized to LF
// because Git for Windows checks it out with CRLF under `core.autocrlf`.
pub fn executor_task_xml(executable: &Path, config: &Path, user_sid: &str) -> String {
    let executable = executable.display().to_string();
    fill_placeholders(
        &EXECUTOR_TASK_TEMPLATE.replace("\r\n", "\n"),
        &[
            ("USER_SID", xml_escape(user_sid)),
            ("EXECUTABLE", xml_escape(&executable)),
            ("CONFIG", xml_escape(&config.display().to_string())),
            ("WORKING_DIRECTORY", xml_escape(directory_of(&executable))),
        ],
    )
}

fn directory_of(path: &str) -> &str {
    path.rfind(['\\', '/']).map_or("", |at| &path[..at])
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScheduledTaskState {
    pub state: u32,
    pub enabled: bool,
    pub last_task_result: u32,
    pub last_run_time: Option<String>,
    pub user_sid: Option<String>,
    pub xml: Option<String>,
}

impl ScheduledTaskState {
    pub fn running(&self) -> bool {
        self.state == TASK_STATE_RUNNING
    }

    pub fn runs_as(&self, sid: &str) -> bool {
        self.user_sid
            .as_deref()
            .is_some_and(|principal| principal.eq_ignore_ascii_case(sid))
    }

    pub fn not_ours(&self, name: &str, account: &str) -> String {
        format!(
            "the scheduled task {name} runs as {}, not {account}, so {account} leaves it alone",
            self.user_sid
                .as_deref()
                .unwrap_or("a principal this account cannot read")
        )
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawTaskState {
    state: u32,
    enabled: bool,
    last_task_result: i64,
    #[serde(default)]
    last_run_time: Option<String>,
    #[serde(default)]
    user_sid: Option<String>,
    #[serde(default)]
    xml: Option<String>,
}

// WHY: `LastTaskResult` is an unsigned HRESULT that PowerShell may render either way.
pub fn parse_scheduled_task_query(json: &str) -> Result<Option<ScheduledTaskState>, String> {
    let raw: Option<RawTaskState> = serde_json::from_str(json.trim())
        .map_err(|error| format!("parse the scheduled task's state: {error}"))?;
    Ok(raw.map(|raw| ScheduledTaskState {
        state: raw.state,
        enabled: raw.enabled,
        last_task_result: raw.last_task_result as u32,
        last_run_time: raw.last_run_time.filter(|time| !time.trim().is_empty()),
        user_sid: raw.user_sid.filter(|sid| !sid.trim().is_empty()),
        xml: raw.xml.filter(|xml| !xml.trim().is_empty()),
    }))
}

pub fn runtime_of(task: &ScheduledTaskState) -> ServiceRuntime {
    let benign = [
        0,
        SCHED_S_TASK_RUNNING,
        SCHED_S_TASK_HAS_NOT_RUN,
        SCHED_S_TASK_TERMINATED,
        TICK_IGNORED_WHILE_RUNNING,
        ACTION_FILE_NOT_FOUND,
        ACTION_PATH_NOT_FOUND,
    ];
    ServiceRuntime {
        running: task.running(),
        pid: None,
        last_exit_status: (!task.running() && !benign.contains(&task.last_task_result))
            .then_some(task.last_task_result as i32),
        restarts: None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskMismatch {
    pub field: &'static str,
    pub expected: String,
    pub found: String,
}

impl std::fmt::Display for TaskMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let shown = |value: &str| {
            if value.is_empty() {
                "(absent)".to_string()
            } else {
                format!("`{value}`")
            }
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

enum Read {
    Text {
        path: &'static str,
        default: &'static str,
        fold_case: bool,
    },
    Children(&'static str),
    Present(&'static str),
}

// WHY: Not compared: the description, the security descriptor (the scheduler does not export it),
// the trigger's start boundary, and the enabled flag, which is state rather than shape.
const TASK_FIELDS: &[(&str, Read)] = &[
    ("actions", Read::Children("Actions")),
    (
        "the action's program",
        Read::Text {
            path: "Actions/Exec/Command",
            default: "",
            fold_case: true,
        },
    ),
    (
        "the action's arguments",
        Read::Text {
            path: "Actions/Exec/Arguments",
            default: "",
            fold_case: true,
        },
    ),
    (
        "the action's working directory",
        Read::Text {
            path: "Actions/Exec/WorkingDirectory",
            default: "",
            fold_case: true,
        },
    ),
    (
        "the principal's logon type",
        Read::Text {
            path: "Principals/Principal/LogonType",
            default: "",
            fold_case: false,
        },
    ),
    (
        "the principal's run level",
        Read::Text {
            path: "Principals/Principal/RunLevel",
            default: "LeastPrivilege",
            fold_case: false,
        },
    ),
    ("triggers", Read::Children("Triggers")),
    (
        "the trigger's repetition interval",
        Read::Text {
            path: "Triggers/TimeTrigger/Repetition/Interval",
            default: "",
            fold_case: false,
        },
    ),
    (
        "the trigger's repetition duration",
        Read::Text {
            path: "Triggers/TimeTrigger/Repetition/Duration",
            default: "",
            fold_case: false,
        },
    ),
    (
        "the trigger's enabled flag",
        Read::Text {
            path: "Triggers/TimeTrigger/Enabled",
            default: "true",
            fold_case: false,
        },
    ),
    (
        "the multiple-instances policy",
        Read::Text {
            path: "Settings/MultipleInstancesPolicy",
            default: "IgnoreNew",
            fold_case: false,
        },
    ),
    (
        "restart on failure",
        Read::Present("Settings/RestartOnFailure"),
    ),
    (
        "the priority",
        Read::Text {
            path: "Settings/Priority",
            default: "7",
            fold_case: false,
        },
    ),
    (
        "the execution time limit",
        Read::Text {
            path: "Settings/ExecutionTimeLimit",
            default: "PT72H",
            fold_case: false,
        },
    ),
    (
        "start when available",
        Read::Text {
            path: "Settings/StartWhenAvailable",
            default: "false",
            fold_case: false,
        },
    ),
    (
        "disallow start on batteries",
        Read::Text {
            path: "Settings/DisallowStartIfOnBatteries",
            default: "true",
            fold_case: false,
        },
    ),
    (
        "stop when going on batteries",
        Read::Text {
            path: "Settings/StopIfGoingOnBatteries",
            default: "true",
            fold_case: false,
        },
    ),
    (
        "allow hard terminate",
        Read::Text {
            path: "Settings/AllowHardTerminate",
            default: "true",
            fold_case: false,
        },
    ),
    (
        "allow start on demand",
        Read::Text {
            path: "Settings/AllowStartOnDemand",
            default: "true",
            fold_case: false,
        },
    ),
    (
        "run only if network available",
        Read::Text {
            path: "Settings/RunOnlyIfNetworkAvailable",
            default: "false",
            fold_case: false,
        },
    ),
    (
        "stop on idle end",
        Read::Text {
            path: "Settings/IdleSettings/StopOnIdleEnd",
            default: "true",
            fold_case: false,
        },
    ),
];

struct TaskDocument(Vec<(String, String)>);

impl TaskDocument {
    fn parse(xml: &str) -> Result<Self, String> {
        use quick_xml::events::Event;
        let mut reader = quick_xml::Reader::from_str(xml);
        let mut stack: Vec<String> = Vec::new();
        let mut elements: Vec<(String, String)> = Vec::new();
        let mut open: Vec<usize> = Vec::new();
        let error = |error: &dyn std::fmt::Display| format!("parse the task definition: {error}");
        loop {
            match reader.read_event().map_err(|e| error(&e))? {
                Event::Start(start) => {
                    stack.push(String::from_utf8_lossy(start.local_name().as_ref()).into_owned());
                    elements.push((stack[1..].join("/"), String::new()));
                    open.push(elements.len() - 1);
                }
                Event::Empty(empty) => {
                    stack.push(String::from_utf8_lossy(empty.local_name().as_ref()).into_owned());
                    elements.push((stack[1..].join("/"), String::new()));
                    stack.pop();
                }
                Event::End(_) => {
                    stack.pop();
                    open.pop();
                }
                Event::Text(text) => {
                    if let Some(&index) = open.last() {
                        elements[index]
                            .1
                            .push_str(&text.decode().map_err(|e| error(&e))?);
                    }
                }
                Event::CData(data) => {
                    if let Some(&index) = open.last() {
                        elements[index]
                            .1
                            .push_str(&data.decode().map_err(|e| error(&e))?);
                    }
                }
                Event::GeneralRef(reference) => {
                    let resolved = match reference.resolve_char_ref().map_err(|e| error(&e))? {
                        Some(ch) => ch.to_string(),
                        None => {
                            let name = reference.decode().map_err(|e| error(&e))?;
                            quick_xml::escape::resolve_predefined_entity(&name)
                                .ok_or_else(|| error(&format!("unknown entity &{name};")))?
                                .to_string()
                        }
                    };
                    if let Some(&index) = open.last() {
                        elements[index].1.push_str(&resolved);
                    }
                }
                Event::Eof => break,
                _ => {}
            }
        }
        if elements.is_empty() {
            return Err("parse the task definition: it has no root element".into());
        }
        Ok(Self(elements))
    }

    fn text(&self, path: &str) -> Option<String> {
        self.0
            .iter()
            .find(|(element, _)| element == path)
            .map(|(_, text)| text.trim().to_string())
    }

    fn children(&self, path: &str) -> String {
        let prefix = format!("{path}/");
        self.0
            .iter()
            .filter_map(|(element, _)| element.strip_prefix(&prefix))
            .filter(|rest| !rest.contains('/'))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn read(&self, read: &Read) -> String {
        match read {
            Read::Text { path, default, .. } => {
                self.text(path).unwrap_or_else(|| default.to_string())
            }
            Read::Children(path) => self.children(path),
            Read::Present(path) => {
                if self.text(path).is_some() {
                    "present".into()
                } else {
                    String::new()
                }
            }
        }
    }
}

pub fn verify_executor_task(
    expected_xml: &str,
    registered_xml: &str,
    registered_user_sid: Option<&str>,
) -> Result<Vec<TaskMismatch>, String> {
    let expected = TaskDocument::parse(expected_xml)?;
    let registered = TaskDocument::parse(registered_xml)?;
    let mut mismatches = Vec::new();

    let wanted_sid = expected
        .text("Principals/Principal/UserId")
        .unwrap_or_default();
    let found_principal = registered_user_sid
        .map(str::to_string)
        .or_else(|| registered.text("Principals/Principal/UserId"))
        .unwrap_or_default();
    if !wanted_sid.eq_ignore_ascii_case(&found_principal) {
        mismatches.push(TaskMismatch {
            field: "the principal",
            expected: wanted_sid,
            found: found_principal,
        });
    }

    for (field, read) in TASK_FIELDS {
        let wanted = expected.read(read);
        let found = registered.read(read);
        let same = match read {
            Read::Text {
                fold_case: true, ..
            } => wanted.to_lowercase() == found.to_lowercase(),
            _ => wanted == found,
        };
        if !same {
            mismatches.push(TaskMismatch {
                field,
                expected: wanted,
                found,
            });
        }
    }
    Ok(mismatches)
}

pub fn setup_remedy(account: &str, overrides: &[String]) -> String {
    let mut command = format!(
        "powershell -ExecutionPolicy Bypass -File .\\scripts\\setup-self-hosted-runner-windows.ps1 -ExecutorUser {account}"
    );
    for argument in overrides {
        command.push(' ');
        command.push_str(argument);
    }
    format!(
        "from an elevated PowerShell on this machine, in a Cairn checkout, run `{command}`, then enroll \
         the machine again"
    )
}

pub fn setup_overrides(task: &ExecutorTask<'_>, profile: Option<&str>) -> Vec<String> {
    let differs = |actual: &Path, default: Option<String>| {
        default.is_none_or(|default| !actual.display().to_string().eq_ignore_ascii_case(&default))
    };
    let profile = profile.map(|profile| profile.trim_end_matches(['\\', '/']).to_string());
    let mut overrides = Vec::new();
    if differs(
        task.executable,
        profile
            .as_ref()
            .map(|profile| format!("{profile}\\.local\\bin\\cairn-exec.exe")),
    ) {
        overrides.push(format!("-ExecutorBinary \"{}\"", task.executable.display()));
    }
    if differs(
        task.config,
        profile
            .as_ref()
            .map(|profile| format!("{profile}\\.cairn-exec\\executor.json")),
    ) {
        overrides.push(format!("-ExecutorConfig \"{}\"", task.config.display()));
    }
    overrides
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRefusal {
    pub hresult: Option<u32>,
    pub message: String,
}

impl TaskRefusal {
    fn describe(&self, name: &str, operation: &str, account: &str, remedy: &str) -> String {
        if self.hresult == Some(E_ACCESSDENIED) {
            format!(
                "{account} may not {operation} the scheduled task {name}: a task by that name exists that \
                 this account cannot operate, registered by hand or by an older setup script. Remove it as \
                 an administrator (`schtasks /delete /tn {name} /f`), then {remedy}"
            )
        } else {
            format!("{operation} the scheduled task {name}: {}", self.message)
        }
    }
}

pub trait TaskHost {
    fn account(&self) -> String;
    fn profile(&self) -> Option<String>;
    fn user_sid(&self) -> Result<String, String>;
    fn query(&self, name: &str) -> Result<Option<ScheduledTaskState>, String>;
    fn run(&self, name: &str) -> Result<(), TaskRefusal>;
    fn end(&self, name: &str) -> Result<(), TaskRefusal>;
    fn retired_run_value(&self) -> Result<Option<String>, String>;
    fn delete_retired_run_value(&self) -> Result<(), String>;
    fn terminate_run_value_processes(
        &self,
        command_line: &str,
    ) -> Result<Vec<TerminatedProcess>, String>;
    fn terminate_instances(
        &self,
        program: &Path,
        argument_sets: &[Vec<String>],
    ) -> Result<Vec<TerminatedProcess>, String>;
    fn find_instances(
        &self,
        program: &Path,
        argument_sets: &[Vec<String>],
    ) -> Result<Vec<u32>, String>;
    fn sleep(&self, duration: Duration);
}

#[derive(Debug, Clone)]
pub struct ExecutorTask<'a> {
    pub name: &'a str,
    pub executable: &'a Path,
    pub config: &'a Path,
}

impl ExecutorTask<'_> {
    fn instance_arguments(&self) -> Vec<Vec<String>> {
        let config = self.config.display().to_string();
        ["supervise", "run"]
            .iter()
            .map(|subcommand| vec![subcommand.to_string(), "--config".into(), config.clone()])
            .collect()
    }
}

impl ExecutorTask<'_> {
    fn installed_marker(&self) -> Option<std::path::PathBuf> {
        self.config
            .parent()
            .map(|home| home.join(EXECUTOR_INSTALLED_MARKER))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct StartWait {
    pub poll: Duration,
    pub timeout: Duration,
}

impl Default for StartWait {
    fn default() -> Self {
        Self {
            poll: Duration::from_millis(500),
            timeout: Duration::from_secs(15),
        }
    }
}

fn evict_retired_run_value(host: &dyn TaskHost) -> Result<Vec<TerminatedProcess>, String> {
    let Some(command_line) = host.retired_run_value()? else {
        return Ok(Vec::new());
    };
    host.delete_retired_run_value()?;
    host.terminate_run_value_processes(&command_line)
}

// WHY: Never spawns the daemon itself: a process started from an ssh session dies with it.
pub fn install(
    task: &ExecutorTask<'_>,
    host: &dyn TaskHost,
    wait: StartWait,
) -> Result<Vec<TerminatedProcess>, String> {
    let name = task.name;
    let account = host.account();
    let remedy = setup_remedy(&account, &setup_overrides(task, host.profile().as_deref()));
    let ended = evict_retired_run_value(host)?;

    let expected = executor_task_xml(task.executable, task.config, &host.user_sid()?);
    let Some(registered) = host.query(name)? else {
        return Err(format!(
            "no scheduled task named {name} is registered on this machine. Registering it needs an \
             administrator once per machine: {remedy}"
        ));
    };
    let definition = registered.xml.as_deref().ok_or_else(|| {
        format!(
            "the scheduled task {name} exists but its definition could not be read by {account}"
        )
    })?;
    let mismatches = verify_executor_task(&expected, definition, registered.user_sid.as_deref())?;
    if !mismatches.is_empty() {
        let listed = mismatches
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        return Err(format!(
            "the scheduled task {name} is not the one this executor runs: {listed}. To register it \
             again, {remedy}"
        ));
    }
    if !registered.enabled {
        return Err(format!(
            "the scheduled task {name} is disabled. To register it again, {remedy}"
        ));
    }
    // WHY: Written before the start, so the supervisor this start launches runs.
    let marker = task
        .installed_marker()
        .ok_or_else(|| format!("the config {} names no home", task.config.display()))?;
    std::fs::write(&marker, b"installed by cairn-exec service install\n").map_err(|error| {
        format!(
            "mark the executor installed at {}: {error}",
            marker.display()
        )
    })?;

    if registered.running() {
        host.end(name)
            .map_err(|refusal| refusal.describe(name, "end", &account, &remedy))?;
        let deadline = Instant::now() + wait.timeout;
        while host.query(name)?.is_some_and(|task| task.running()) {
            if Instant::now() >= deadline {
                return Err(format!(
                    "the scheduled task {name} was ended but still reports its previous instance running"
                ));
            }
            host.sleep(wait.poll);
        }
    }

    let before = host.query(name)?.and_then(|task| task.last_run_time);
    host.run(name)
        .map_err(|refusal| refusal.describe(name, "start", &account, &remedy))?;
    let deadline = Instant::now() + wait.timeout;
    loop {
        let Some(now) = host.query(name)? else {
            return Err(format!(
                "the scheduled task {name} was removed while it was starting"
            ));
        };
        if now.running() {
            return Ok(ended);
        }
        if now.last_task_result == ERROR_LOGON_TYPE_NOT_GRANTED {
            return Err(format!(
                "the scheduled task {name} could not start: {account} lacks 'Log on as a batch job' \
                 (0x{ERROR_LOGON_TYPE_NOT_GRANTED:08X}). Granting it needs an administrator: {remedy}"
            ));
        }
        if now.last_task_result == ERROR_LOGON_FAILURE {
            return Err(format!(
                "the scheduled task {name} could not start: the password Task Scheduler stores for \
                 {account} no longer logs on (0x{ERROR_LOGON_FAILURE:08X}), so it was changed since the \
                 task was registered. Registering it again sets a new one: {remedy}"
            ));
        }
        let ran = now.last_run_time.is_some() && now.last_run_time != before;
        if ran
            && ![
                SCHED_S_TASK_RUNNING,
                SCHED_S_TASK_HAS_NOT_RUN,
                TICK_IGNORED_WHILE_RUNNING,
            ]
            .contains(&now.last_task_result)
        {
            return Err(format!(
                "the scheduled task {name} started and its action exited at once with 0x{:08X}; \
                 the supervisor's reason is in {}",
                now.last_task_result,
                task.config.with_file_name("exec.err.log").display()
            ));
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "the scheduled task {name} did not report its instance running within {}s (state {}, last result 0x{:08X})",
                wait.timeout.as_secs(),
                now.state,
                now.last_task_result
            ));
        }
        host.sleep(wait.poll);
    }
}

pub fn uninstall(
    task: &ExecutorTask<'_>,
    host: &dyn TaskHost,
) -> Result<Vec<TerminatedProcess>, String> {
    let name = task.name;
    let account = host.account();
    let remedy = setup_remedy(&account, &setup_overrides(task, host.profile().as_deref()));
    let mut errors = Vec::new();
    if let Some(marker) = task.installed_marker() {
        match std::fs::remove_file(&marker) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => errors.push(format!(
                "withdraw the installed marker {}: {error}",
                marker.display()
            )),
        }
    }
    if let Some(state) = host.query(name)?.filter(ScheduledTaskState::running) {
        match host.user_sid() {
            Ok(sid) if state.runs_as(&sid) => {
                if let Err(refusal) = host.end(name) {
                    errors.push(refusal.describe(name, "end", &account, &remedy));
                }
            }
            Ok(_) => errors.push(state.not_ours(name, &account)),
            Err(error) => errors.push(error),
        }
    }
    let mut ended = match evict_retired_run_value(host) {
        Ok(ended) => ended,
        Err(error) => {
            errors.push(error);
            Vec::new()
        }
    };
    let instances = task.instance_arguments();
    match host.terminate_instances(task.executable, &instances) {
        Ok(strays) => ended.extend(strays),
        Err(error) => errors.push(error),
    }
    match host.find_instances(task.executable, &instances) {
        Ok(left) if left.is_empty() => {}
        Ok(left) => errors.push(format!(
            "executor processes are still running after the uninstall: {}",
            left.iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        )),
        Err(error) => errors.push(error),
    }
    if errors.is_empty() {
        Ok(ended)
    } else {
        Err(errors.join("; "))
    }
}

// WHY: The task is neither ended nor deleted: ending it would end the caller through the
// supervisor's job, and the account could never register it again.
pub fn unregister_from_within(_task: &ExecutorTask<'_>, host: &dyn TaskHost) -> Result<(), String> {
    if host.retired_run_value()?.is_some() {
        host.delete_retired_run_value()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
