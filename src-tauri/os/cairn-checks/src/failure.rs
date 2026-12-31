use crate::cache::{InfraRepairDomain, SuppressedCheck};
use cairn_common::executor_protocol::{CellExecutionMeta, CellOutcome};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CheckExecResult {
    pub exit_code: Option<i32>,
    pub output: String,
    pub timed_out: bool,
    pub duration_ms: Option<i64>,
    pub provenance: Option<CellExecutionMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unapplied_changes: Vec<String>,
    #[serde(skip)]
    #[doc(hidden)]
    pub publication: Option<crate::run::batch::PublicationCoordination>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Copy)]
pub enum SubstrateFailureShape {
    Dispatch,
    Capacity,
    MachineUnreachable,
    NoReachableMachine,
    Draining,
    NoMachine,
    Preparation,
    EnvironmentRetired,
    Result,
    OutcomeUnknown,
    Storage,
    RunnerFault,
    CommandStalled,
    CommandPreempted,
    CommandOomKilled,
    BuildVolumeAbsent,
    BuildVolumeLost,
    MeasurementBlind,
}

impl SubstrateFailureShape {
    pub fn lead(self) -> &'static str {
        match self {
            Self::Dispatch => "Cairn could not start this check.",
            Self::Capacity => {
                "Cairn could not obtain the capacity to run this check before its deadline."
            }
            Self::MachineUnreachable => "Cairn lost contact with the machine running this check.",
            Self::NoReachableMachine => "Cairn had no reachable machine to hand this check to.",
            Self::Draining => {
                "The machine that runs checks is being taken out of service, so this check did not start."
            }
            Self::NoMachine => {
                "No machine available to Cairn can run this check's platform or toolchain."
            }
            Self::Preparation => {
                "Cairn could not prepare a working environment for this check."
            }
            Self::EnvironmentRetired => {
                "The working environment this check was given could not be made ready, so Cairn took it out of service."
            }
            Self::Result => "This check ran, but Cairn could not record its result.",
            Self::OutcomeUnknown => {
                "Cairn lost track of this check on the machine it was handed to, so whether it ran is unknown."
            }
            Self::Storage => "Cairn's own storage for this check failed.",
            Self::RunnerFault => {
                "Cairn's runner lost track of this check's result, which is a bug in Cairn rather than a machine failure."
            }
            Self::CommandStalled => {
                "This check stopped making progress, so Cairn stopped it before it produced a verdict."
            }
            Self::CommandPreempted => {
                "Cairn stopped this check before it produced a verdict to make room for an inference model loading on its machine. It is run again elsewhere; this is not a verdict on the code."
            }
            Self::CommandOomKilled => {
                "The machine ran out of memory while this check ran, and the kernel killed part of it. That is the machine's capacity, not a verdict on the code."
            }
            Self::BuildVolumeAbsent => {
                "The machine that would run this check keeps its cells on a volume that is not mounted, so this check did not start there."
            }
            Self::BuildVolumeLost => {
                "The volume holding this check's working tree went away while it ran, so whatever it reported is not a verdict on the code."
            }
            Self::MeasurementBlind => {
                "The machines that can run this check were refusing new work because Cairn could not read their current load, so this check did not start. That clears on its own when they report again."
            }
        }
    }

    // WHY: Stored shape tokens survive Rust variant renames.
    pub fn stored(self) -> &'static str {
        match self {
            Self::Dispatch => "dispatch",
            Self::Capacity => "capacity",
            Self::MachineUnreachable => "machine_unreachable",
            Self::NoReachableMachine => "no_reachable_machine",
            Self::Draining => "draining",
            Self::NoMachine => "no_machine",
            Self::Preparation => "preparation",
            Self::EnvironmentRetired => "environment_retired",
            Self::Result => "result",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Storage => "storage",
            Self::RunnerFault => "runner_fault",
            Self::CommandStalled => "command_stalled",
            Self::CommandPreempted => "command_preempted",
            Self::CommandOomKilled => "command_oom_killed",
            Self::BuildVolumeAbsent => "build_volume_absent",
            Self::BuildVolumeLost => "build_volume_lost",
            Self::MeasurementBlind => "measurement_blind",
        }
    }

    pub fn from_stored(token: &str) -> Option<Self> {
        Some(match token {
            "dispatch" => Self::Dispatch,
            "capacity" => Self::Capacity,
            "machine_unreachable" => Self::MachineUnreachable,
            "no_reachable_machine" => Self::NoReachableMachine,
            "draining" => Self::Draining,
            "no_machine" => Self::NoMachine,
            "preparation" => Self::Preparation,
            "environment_retired" => Self::EnvironmentRetired,
            "result" => Self::Result,
            "outcome_unknown" => Self::OutcomeUnknown,
            "storage" => Self::Storage,
            "runner_fault" => Self::RunnerFault,
            "command_stalled" => Self::CommandStalled,
            "command_preempted" => Self::CommandPreempted,
            "command_oom_killed" => Self::CommandOomKilled,
            "build_volume_absent" => Self::BuildVolumeAbsent,
            "build_volume_lost" => Self::BuildVolumeLost,
            "measurement_blind" => Self::MeasurementBlind,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckFailureKind {
    TimedOut,
    SpawnError,
    Killed,
    Infrastructure,
    Environment,
    Unclassified,
    Selection,
    Prerequisite,
    Capacity,
    RunnerError,
    NotPlaceable,
    UnknownExecutorName,
    ConfigUnreadable,
    Cancelled,
    BaseCompileHeld,
}

impl CheckFailureKind {
    pub fn is_infrastructure(self) -> bool {
        matches!(
            self,
            CheckFailureKind::TimedOut
                | CheckFailureKind::SpawnError
                | CheckFailureKind::Infrastructure
                | CheckFailureKind::Capacity
                | CheckFailureKind::RunnerError
                | CheckFailureKind::NotPlaceable
                | CheckFailureKind::UnknownExecutorName
                | CheckFailureKind::ConfigUnreadable
        )
    }

    pub fn attempted_nothing(self) -> bool {
        matches!(
            self,
            CheckFailureKind::NotPlaceable
                | CheckFailureKind::UnknownExecutorName
                | CheckFailureKind::ConfigUnreadable
        )
    }

    pub fn is_verdict_about_the_code(self) -> bool {
        !self.is_infrastructure()
            && !matches!(
                self,
                CheckFailureKind::Cancelled | CheckFailureKind::BaseCompileHeld
            )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            CheckFailureKind::TimedOut => "timed_out",
            CheckFailureKind::SpawnError => "spawn_error",
            CheckFailureKind::Killed => "killed",
            CheckFailureKind::Infrastructure => "infrastructure",
            CheckFailureKind::Environment => "environment",
            CheckFailureKind::Unclassified => "unclassified",
            CheckFailureKind::Selection => "selection",
            CheckFailureKind::Prerequisite => "prerequisite",
            CheckFailureKind::Capacity => "capacity",
            CheckFailureKind::RunnerError => "runner_error",
            CheckFailureKind::NotPlaceable => "not_placeable",
            CheckFailureKind::UnknownExecutorName => "unknown_executor_name",
            CheckFailureKind::ConfigUnreadable => "config_unreadable",
            CheckFailureKind::Cancelled => "cancelled",
            CheckFailureKind::BaseCompileHeld => "base_compile_held",
        }
    }

    pub fn from_stored(s: &str) -> Option<Self> {
        match s {
            "timed_out" => Some(CheckFailureKind::TimedOut),
            "spawn_error" => Some(CheckFailureKind::SpawnError),
            "killed" => Some(CheckFailureKind::Killed),
            "infrastructure" => Some(CheckFailureKind::Infrastructure),
            "environment" => Some(CheckFailureKind::Environment),
            "unclassified" => Some(CheckFailureKind::Unclassified),
            "selection" => Some(CheckFailureKind::Selection),
            "prerequisite" => Some(CheckFailureKind::Prerequisite),
            "capacity" => Some(CheckFailureKind::Capacity),
            "runner_error" => Some(CheckFailureKind::RunnerError),
            "not_placeable" => Some(CheckFailureKind::NotPlaceable),
            "unknown_executor_name" => Some(CheckFailureKind::UnknownExecutorName),
            "config_unreadable" => Some(CheckFailureKind::ConfigUnreadable),
            "cancelled" => Some(CheckFailureKind::Cancelled),
            _ => None,
        }
    }

    pub fn describe(self, duration_ms: i64) -> String {
        match self {
            CheckFailureKind::TimedOut => {
                format!("timed out after {}", format_timeout_budget(duration_ms))
            }
            CheckFailureKind::SpawnError => "failed to spawn".to_string(),
            CheckFailureKind::Killed => "killed (signal)".to_string(),
            CheckFailureKind::Infrastructure => "infrastructure/toolchain failure".to_string(),
            CheckFailureKind::Environment => {
                "environment cannot build this crate cone on this machine — unverified".to_string()
            }
            CheckFailureKind::Unclassified => {
                "failure could not be classified — needs investigation".to_string()
            }
            CheckFailureKind::Selection => "test selection matched no tests".to_string(),
            CheckFailureKind::Prerequisite => {
                "a prerequisite step failed before the suite ran — not the suite's verdict"
                    .to_string()
            }
            CheckFailureKind::Capacity => "executor capacity unavailable".to_string(),
            CheckFailureKind::RunnerError => "test runner failed".to_string(),
            CheckFailureKind::NotPlaceable => {
                "not placeable — no machine in the fleet can run it".to_string()
            }
            CheckFailureKind::UnknownExecutorName => {
                "Configuration error: unknown executor.name".to_string()
            }
            CheckFailureKind::ConfigUnreadable => {
                "not run — this build cannot read the project's .cairn/config.yaml".to_string()
            }
            CheckFailureKind::Cancelled => "cancelled".to_string(),
            CheckFailureKind::BaseCompileHeld => "held by a main compile break".to_string(),
        }
    }
}

pub fn format_timeout_budget(duration_ms: i64) -> String {
    if duration_ms >= 60_000 {
        format!("{}m", (duration_ms as f64 / 60_000.0).round() as i64)
    } else {
        format!("{}s", (duration_ms as f64 / 1000.0).round() as i64)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RustcSpan {
    pub file: String,
    pub line: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RustcDiagnostic {
    pub code: Option<String>,
    pub message: String,
    #[serde(default)]
    pub package: Option<String>,
    pub primary: RustcSpan,
    #[serde(default)]
    pub secondary: Vec<RustcSpan>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct HostEndedCompile {
    pub by: HostEnding,
    pub krate: Option<String>,
    pub evidence_line: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum HostEnding {
    Signal(&'static str),
    Storage(&'static str),
    WriteDenied(&'static str),
}

impl HostEndedCompile {
    pub fn describe(&self) -> String {
        let krate = self
            .krate
            .as_ref()
            .map(|krate| format!(" while compiling `{krate}`"))
            .unwrap_or_default();
        match self.by {
            HostEnding::Signal(signal) => {
                format!("a compiler process was killed by {signal}{krate}")
            }
            HostEnding::Storage(error) => format!("the host's storage failed ({error}){krate}"),
            // WHY: Cargo schedules affected crates in varying order; naming one would destabilize the breaker's signature.
            HostEnding::WriteDenied(error) => format!(
                "the operating system refused the compiler's write of its build output \
                 ({error}), a refusal that recurs on this machine until its write access to \
                 that directory changes, not one that clears with time"
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct CompilerDiagnostic {
    pub code: String,
    pub message: String,
    pub sites: Vec<(String, u32, u32)>,
    #[serde(default)]
    pub labels: std::collections::BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct CompileFingerprint {
    pub crates: std::collections::BTreeSet<String>,
    pub diagnostics: std::collections::BTreeSet<CompilerDiagnostic>,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CompileTarget {
    Lib,
    LibTest,
    BinTest,
    Test,
    Bin,
}

impl CompileTarget {
    fn from_footer(kind: &str) -> Option<Self> {
        Some(match kind {
            "(lib)" => Self::Lib,
            "(lib test)" => Self::LibTest,
            "(bin test)" => Self::BinTest,
            "(test)" => Self::Test,
            "(bin)" => Self::Bin,
            _ => return None,
        })
    }
}

pub type CompileTargets =
    std::collections::BTreeMap<String, std::collections::BTreeSet<CompileTarget>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompileFailure {
    pub fingerprint: CompileFingerprint,
    pub targets: CompileTargets,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StoredCompileEvidence {
    Failed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fingerprint: Option<CompileFingerprint>,
        command: String,
        #[serde(default)]
        cargo_packages: std::collections::BTreeSet<(String, String)>,
        #[serde(default)]
        targets: CompileTargets,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        diagnostics: Vec<RustcDiagnostic>,
        #[serde(default, skip_serializing_if = "is_zero")]
        diagnostics_omitted: usize,
    },
    Passed {
        command: String,
        #[serde(default)]
        compiled_crates: std::collections::BTreeSet<String>,
    },
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

const MAX_COMPILE_EVIDENCE_BYTES: usize = 64 * 1024;

impl StoredCompileEvidence {
    pub fn has_signature(&self) -> bool {
        !matches!(
            self,
            Self::Failed {
                fingerprint: None,
                ..
            }
        )
    }

    pub fn failure(&self) -> Option<CompileFailure> {
        let Self::Failed {
            fingerprint: Some(fingerprint),
            targets,
            ..
        } = self
        else {
            return None;
        };
        let targets = if targets.is_empty() {
            fingerprint
                .crates
                .iter()
                .map(|krate| (krate.clone(), [CompileTarget::Lib].into()))
                .collect()
        } else {
            targets.clone()
        };
        Some(CompileFailure {
            fingerprint: fingerprint.clone(),
            targets,
        })
    }
}

pub fn main_compile_evidence(
    enabled: bool,
    command: &str,
    exit: Option<i32>,
    parsed: Option<&crate::check_parsers::ParsedCheckResult>,
    output: &str,
) -> Option<String> {
    if !enabled || command.len() > 4096 {
        return None;
    }
    let evidence = match exit? {
        0 if parsed.map_or_else(
            || !crate::check_parsers::is_test_runner_command(command),
            |result| {
                result.unverified.is_none()
                    && (!result.is_test_runner()
                        || (result.complete && result.passed > 0 && result.failed == 0))
            },
        ) =>
        {
            StoredCompileEvidence::Passed {
                command: command.into(),
                compiled_crates: parsed
                    .and_then(|result| result.phases.as_ref())
                    .into_iter()
                    .flat_map(|phases| &phases.passes)
                    .flat_map(|pass| pass.compiled_crates.iter().cloned())
                    .collect(),
            }
        }
        0 => return None,
        _ => {
            if parsed.is_some_and(|result| result.is_test_runner() && result.failed > 0) {
                return None;
            }
            let diagnostics = parsed
                .map(|result| result.compile_diagnostics.clone())
                .unwrap_or_default();
            let (fingerprint, targets) = match compile_failure(output, |path| {
                (path.len() <= 4096).then(|| path.to_string())
            }) {
                Some(CompileFailure {
                    fingerprint,
                    targets,
                }) => (Some(fingerprint), targets),
                None if !diagnostics.is_empty() => (None, CompileTargets::new()),
                None => return None,
            };
            StoredCompileEvidence::Failed {
                fingerprint,
                command: command.into(),
                cargo_packages: reported_cargo_packages(output),
                targets,
                diagnostics,
                diagnostics_omitted: 0,
            }
        }
    };
    bounded_compile_evidence(evidence)
}

fn bounded_compile_evidence(mut evidence: StoredCompileEvidence) -> Option<String> {
    loop {
        let json = serde_json::to_string(&evidence).ok()?;
        if json.len() <= MAX_COMPILE_EVIDENCE_BYTES {
            return Some(json);
        }
        let StoredCompileEvidence::Failed {
            fingerprint,
            diagnostics,
            diagnostics_omitted,
            ..
        } = &mut evidence
        else {
            return None;
        };
        if diagnostics.pop().is_some() {
            *diagnostics_omitted += 1;
            if fingerprint.is_none() && diagnostics.is_empty() {
                return None;
            }
        } else if *diagnostics_omitted > 0 {
            *diagnostics_omitted = 0;
        } else {
            return None;
        }
    }
}

pub fn reported_cargo_packages(output: &str) -> std::collections::BTreeSet<(String, String)> {
    output
        .lines()
        .filter_map(|line| {
            let progress = line.trim_start();
            let package = progress
                .strip_prefix("Checking ")
                .or_else(|| progress.strip_prefix("Compiling "))?;
            let name = package.split_ascii_whitespace().next()?;
            let (_, dir) = package.rsplit_once(" (")?;
            let dir = dir.strip_suffix(')')?.replace('\\', "/");
            (dir.len() <= 4096 && (dir.starts_with('/') || dir.as_bytes().get(1) == Some(&b':')))
                .then(|| (name.to_string(), dir))
        })
        .collect()
}

fn compiler_wrapper_exit(line: &str) -> bool {
    ["error: script ", "error: command "]
        .iter()
        .filter_map(|prefix| line.strip_prefix(prefix))
        .any(|rest| {
            ['`', '"'].iter().any(|&quote| {
                rest.strip_prefix(quote)
                    .and_then(|rest| rest.rsplit_once(&format!("{quote} exited with code ")))
                    .is_some_and(|(command, code)| {
                        !command.is_empty() && code.parse::<u8>().is_ok_and(|exit| exit != 0)
                    })
            })
        })
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CompileSite {
    pub file: String,
    pub line: u32,
    pub column: Option<u32>,
    pub end: Option<(u32, u32)>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CompileErrorRecord {
    pub code: String,
    pub message: String,
    pub primary: Vec<CompileSite>,
    pub secondary: Vec<CompileSite>,
}

pub fn rust_error_code(code: &str) -> bool {
    code.strip_prefix('E')
        .is_some_and(|digits| digits.len() == 4 && digits.bytes().all(|b| b.is_ascii_digit()))
}

pub fn cargo_json_compile_errors(output: &str) -> Option<Vec<CompileErrorRecord>> {
    #[derive(serde::Deserialize)]
    struct Span {
        file_name: String,
        line_start: u32,
        column_start: u32,
        line_end: u32,
        column_end: u32,
        is_primary: bool,
    }
    impl Span {
        fn site(self) -> Option<CompileSite> {
            let start = (self.line_start, self.column_start);
            let end = (self.line_end, self.column_end);
            (!self.file_name.is_empty() && start.0 > 0 && start.1 > 0 && end >= start).then_some(
                CompileSite {
                    file: self.file_name,
                    line: start.0,
                    column: Some(start.1),
                    end: Some(end),
                },
            )
        }
    }
    #[derive(serde::Deserialize)]
    struct Code {
        code: String,
    }
    #[derive(serde::Deserialize)]
    struct Diagnostic {
        level: String,
        message: String,
        code: Option<Code>,
        #[serde(default)]
        spans: Vec<Span>,
        #[serde(default)]
        children: Vec<Diagnostic>,
    }

    let mut records = Vec::new();
    let mut failed_build = false;
    for line in output.lines().map(str::trim) {
        if incomplete_compile_line(line) {
            return None;
        }
        if !line.starts_with('{') {
            continue;
        }
        let value: serde_json::Value = serde_json::from_str(line).ok()?;
        match value.get("reason").and_then(serde_json::Value::as_str) {
            Some("build-finished") => {
                if value.get("success")?.as_bool()? {
                    return None;
                }
                failed_build = true;
            }
            Some("compiler-message") => {
                if failed_build {
                    return None;
                }
                let mut error: Diagnostic =
                    serde_json::from_value(value.get("message")?.clone()).ok()?;
                let Some(code) = error.code.take().map(|code| code.code) else {
                    continue;
                };
                if error.level != "error"
                    || error.message.trim().is_empty()
                    || !rust_error_code(&code)
                {
                    continue;
                }
                let mut record = CompileErrorRecord {
                    code,
                    message: error.message,
                    primary: Vec::new(),
                    secondary: Vec::new(),
                };
                for span in error.spans {
                    let sites = if span.is_primary {
                        &mut record.primary
                    } else {
                        &mut record.secondary
                    };
                    sites.extend(span.site());
                }
                for child in error
                    .children
                    .into_iter()
                    .filter(|child| child.level == "note")
                {
                    record
                        .secondary
                        .extend(child.spans.into_iter().filter_map(Span::site));
                }
                if !record.primary.is_empty() {
                    records.push(record);
                }
            }
            _ => {}
        }
    }
    (failed_build && !records.is_empty()).then_some(records)
}

fn incomplete_compile_line(line: &str) -> bool {
    line.starts_with('…')
        || line.starts_with("[cairn:") && line.contains("output elided")
        || line.contains('\u{1b}')
        || process_signal(line).is_some()
        || output_write_denial(line).is_some()
        || storage_error(line).is_some()
}

fn rustc_error_header(line: &str) -> Option<(&str, &str)> {
    let (code, message) = line.strip_prefix("error[")?.split_once("]: ")?;
    (rust_error_code(code) && !message.is_empty()).then_some((code, message))
}

pub fn compile_failure(
    output: &str,
    resolve: impl Fn(&str) -> Option<String>,
) -> Option<CompileFailure> {
    parse_compile_failure(output, resolve, None)
}

pub fn human_compile_errors(output: &str) -> Option<(CompileFingerprint, Vec<CompileErrorRecord>)> {
    let mut errors = Vec::new();
    let parsed = parse_compile_failure(output, |path| Some(path.into()), Some(&mut errors))?;
    Some((parsed.fingerprint, errors))
}

fn parse_compile_failure(
    output: &str,
    resolve: impl Fn(&str) -> Option<String>,
    mut records: Option<&mut Vec<CompileErrorRecord>>,
) -> Option<CompileFailure> {
    let records_enabled = records.is_some();
    let mut primary_site = None;
    let mut primary_allowed = false;
    let mut targets = CompileTargets::new();
    let mut diagnostics = std::collections::BTreeSet::new();
    let mut current: Option<CompilerDiagnostic> = None;
    let mut reported = 0usize;
    let mut seen = 0usize;
    let mut finish = |diagnostics: &mut std::collections::BTreeSet<_>,
                      current: &mut Option<CompilerDiagnostic>,
                      primary_site: &mut Option<(String, u32, u32)>| {
        if let Some(mut diagnostic) = current.take() {
            if diagnostic.sites.is_empty() {
                return None;
            }
            diagnostic.sites.sort_unstable();
            diagnostic.sites.dedup();
            if let Some(records) = &mut records {
                if let Some(primary) = primary_site.take() {
                    let site = |(file, line, column): &(String, u32, u32)| CompileSite {
                        file: file.clone(),
                        line: *line,
                        column: Some(*column),
                        end: None,
                    };
                    records.push(CompileErrorRecord {
                        code: diagnostic.code.clone(),
                        message: diagnostic.message.clone(),
                        primary: vec![site(&primary)],
                        secondary: diagnostic
                            .sites
                            .iter()
                            .filter(|s| **s != primary)
                            .map(site)
                            .collect(),
                    });
                }
            }
            diagnostics.insert(diagnostic);
        }
        Some(())
    };

    for raw in output.lines() {
        let line = raw.trim();
        if incomplete_compile_line(line) {
            return None;
        }
        if let Some((code, message)) = rustc_error_header(line) {
            seen += 1;
            finish(&mut diagnostics, &mut current, &mut primary_site)?;
            primary_allowed = true;
            current = Some(CompilerDiagnostic {
                code: code.into(),
                message: message.into(),
                sites: Vec::new(),
                labels: std::collections::BTreeSet::new(),
            });
        } else if let Some(subject) = line.strip_prefix("error: could not compile ") {
            finish(&mut diagnostics, &mut current, &mut primary_site)?;
            let rest = subject.strip_prefix('\x60')?;
            let (krate, end) = rest.split_once('\x60')?;
            let (kind, count) = end.trim().split_once(" due to ")?;
            let kind = CompileTarget::from_footer(kind)?;
            if krate.is_empty()
                || !krate
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            {
                return None;
            }
            let count = match count.split_once("; ") {
                Some((errors, warnings)) => {
                    let (tally, noun) = warnings.split_once(' ')?;
                    tally.parse::<usize>().ok()?;
                    if !matches!(noun, "warning emitted" | "warnings emitted") {
                        return None;
                    }
                    errors
                }
                None => count,
            };
            let (count, suffix) = count.split_once(' ')?;
            if !matches!(suffix, "previous error" | "previous errors") {
                return None;
            }
            reported = reported.checked_add(count.parse::<usize>().ok()?)?;
            targets.entry(krate.to_string()).or_default().insert(kind);
        } else if line.starts_with("error") && !compiler_wrapper_exit(line) {
            return None;
        } else if line.starts_with("warning: ")
            || line.starts_with("For more information about this error")
        {
            finish(&mut diagnostics, &mut current, &mut primary_site)?;
        } else if let Some(diagnostic) = current.as_mut() {
            if line.starts_with("note:") || line.starts_with("help:") || line.starts_with("= note:")
            {
                primary_allowed = false;
            }
            if let Some(site) = line
                .strip_prefix("--> ")
                .or_else(|| line.strip_prefix("::: "))
            {
                let (file_and_line, col) = site.rsplit_once(':')?;
                let (path, row) = file_and_line.rsplit_once(':')?;
                let site = (resolve(path)?, row.parse().ok()?, col.parse().ok()?);
                if records_enabled && primary_allowed && line.starts_with("--> ") {
                    primary_site = Some(site.clone());
                    primary_allowed = false;
                }
                diagnostic.sites.push(site);
            } else if let Some(marked) = line.strip_prefix('|').map(str::trim_start) {
                let label = marked.trim_start_matches(['^', '-', '|', ' ']);
                if marked != label && !label.is_empty() {
                    diagnostic.labels.insert(label.to_string());
                }
            }
        }
    }
    finish(&mut diagnostics, &mut current, &mut primary_site)?;
    (seen == reported && !targets.is_empty() && !diagnostics.is_empty()).then(|| CompileFailure {
        fingerprint: CompileFingerprint {
            crates: targets.keys().cloned().collect(),
            diagnostics,
        },
        targets,
    })
}

pub fn host_ended_compile(output: &str) -> Option<HostEndedCompile> {
    let mut by = None;
    let mut krate = None;
    let mut compiling = false;
    let mut in_error = false;
    for (index, line) in output.lines().map(str::trim_start).enumerate() {
        if rustc_error_header(line).is_some() || (in_error && line.starts_with("--> ")) {
            return None;
        }
        if line.starts_with("error") || line.starts_with("warning") {
            in_error = false;
        }
        let subject = line
            .strip_prefix("error: could not compile ")
            .or_else(|| line.strip_prefix("error: failed to run custom build command for "));
        if let Some(subject) = subject {
            compiling = true;
            krate = krate.or_else(|| backticked(subject));
        } else if let Some(storage) = storage_error(line) {
            by = by.or(Some((index, HostEnding::Storage(storage))));
        } else if let Some(denial) = output_write_denial(line) {
            by = by.or(Some((index, HostEnding::WriteDenied(denial))));
        } else if let Some(signal) = process_signal(line) {
            by = by.or(Some((index, HostEnding::Signal(signal))));
        } else if line.starts_with("error: ") {
            in_error = true;
        }
    }
    let (evidence_line, by) = by?;
    compiling.then_some(HostEndedCompile {
        by,
        krate,
        evidence_line,
    })
}

// WHY: OS error numbers differ by platform; match the diagnostic text.
pub fn storage_error(line: &str) -> Option<&'static str> {
    let line = line.to_ascii_lowercase();
    [
        ("no space left on device", "No space left on device"),
        ("input/output error", "Input/output error"),
        (
            "there is not enough space on the disk",
            "There is not enough space on the disk",
        ),
    ]
    .into_iter()
    .find_map(|(needle, words)| line.contains(needle).then_some(words))
}

pub fn output_write_denial(line: &str) -> Option<&'static str> {
    let line = line.to_ascii_lowercase();
    let diagnostic = line.strip_prefix("error: ")?;
    [
        "error writing dependencies to ",
        "could not write output to ",
        "failed to write ",
    ]
    .iter()
    .any(|write| diagnostic.starts_with(write))
    .then_some(())?;
    [
        ("operation not permitted", "Operation not permitted"),
        ("permission denied", "Permission denied"),
    ]
    .into_iter()
    .find_map(|(needle, words)| diagnostic.contains(needle).then_some(words))
}

pub fn backticked(text: &str) -> Option<String> {
    let (name, _) = text.strip_prefix('`')?.split_once('`')?;
    Some(name.to_string())
}

pub fn process_signal(line: &str) -> Option<&'static str> {
    let (_, after) = line.rsplit_once("(signal: ")?;
    let number = after.split(|c: char| !c.is_ascii_digit()).next()?;
    terminating_signal(number.parse().ok()?)
}

#[cfg(test)]
mod compile_fingerprint_tests {
    use super::*;

    const MISMATCH: &str = "\
error[E0308]: mismatched types
   --> os/cairn-core/src/pages/read.rs:284:83
    |
    = note: expected reference
note: function defined here
   --> os/cairn-core/src/mcp/api_client.rs:228:8
    |
";

    #[test]
    fn same_error_in_lib_and_lib_test_has_one_fingerprint_and_keeps_note_path() {
        let lib = "error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error\n";
        let lib_test =
            "error: could not compile \x60cairn-core\x60 (lib test) due to 1 previous error\n";
        let parse = |output: &str| {
            compile_failure(output, |path| Some(format!("src-tauri/{path}")))
                .unwrap()
                .fingerprint
        };
        let one = parse(&format!("{MISMATCH}{lib}"));
        let two = parse(&format!("{MISMATCH}{MISMATCH}{lib}{lib_test}"));
        assert_eq!(one, two);
        assert_eq!(
            one.diagnostics.first().unwrap().sites[0],
            (
                "src-tauri/os/cairn-core/src/mcp/api_client.rs".into(),
                228,
                8
            )
        );
    }

    #[test]
    fn inline_type_mismatch_labels_distinguish_otherwise_identical_diagnostics() {
        let fingerprint = |label| {
            compile_failure(
                &format!("{MISMATCH}    | ^^^^^ {label}\nerror: could not compile \x60cairn-core\x60 (lib) due to 1 previous error"),
                |path| Some(path.to_string()),
            ).unwrap().fingerprint
        };
        assert_ne!(
            fingerprint("expected CallbackRequest"),
            fingerprint("expected JobContext")
        );
    }

    #[test]
    fn bun_wrappers_and_warning_tallies_are_part_of_a_complete_failure() {
        let footer = "error: could not compile `cairn-core` (lib test) due to 1 previous error; 2 warnings emitted";
        for wrapper in [
            "error: script \"check:rust\" exited with code 1",
            "error: script `check:rust` exited with code 1",
            "error: command \"cargo test\" exited with code 101",
        ] {
            let failure = compile_failure(&format!("{MISMATCH}{footer}\n{wrapper}"), |path| {
                Some(path.into())
            })
            .unwrap_or_else(|| panic!("{wrapper}"));
            assert_eq!(
                failure.targets,
                CompileTargets::from([("cairn-core".into(), [CompileTarget::LibTest].into())])
            );
        }
        for refused in [
            "error: script \"check:rust\" exited with code 0",
            "error: script \"\" exited with code 1",
            "error: linker `cc` not found",
        ] {
            assert!(
                compile_failure(&format!("{MISMATCH}{footer}\n{refused}"), |path| Some(
                    path.into()
                ))
                .is_none(),
                "{refused}"
            );
        }
    }

    #[test]
    fn a_row_recorded_without_target_kinds_failed_as_a_library() {
        let legacy = r#"{"kind":"failed","command":"cargo check","fingerprint":{"crates":["cairn-core"],"diagnostics":[]}}"#;
        let evidence: StoredCompileEvidence = serde_json::from_str(legacy).unwrap();
        assert!(evidence.has_signature());
        assert_eq!(
            evidence.failure().unwrap().targets,
            CompileTargets::from([("cairn-core".into(), [CompileTarget::Lib].into())])
        );
        assert!(matches!(
            evidence,
            StoredCompileEvidence::Failed { ref diagnostics, diagnostics_omitted: 0, .. }
                if diagnostics.is_empty()
        ));
    }

    const NEXTEST_CASCADE: &str = include_str!("fixtures/rustc_cascade.nextest.txt");
    const HUMAN_CASCADE: &str = include_str!("fixtures/rustc_cascade.human.txt");
    const CASCADE_DIAGNOSTICS: &str = include_str!("fixtures/rustc_cascade.diagnostics.json");

    fn cascade_diagnostics() -> Vec<RustcDiagnostic> {
        serde_json::from_str(CASCADE_DIAGNOSTICS).unwrap()
    }

    fn parsed_with(parser: &str, diagnostics: &[RustcDiagnostic]) -> ParsedCheckResult {
        serde_json::from_value(serde_json::json!({
            "parser": parser, "passed": 0, "failed": 0, "skipped": 0, "failures": [],
            "compileDiagnostics": diagnostics,
        }))
        .unwrap()
    }

    fn stored(json: &str) -> StoredCompileEvidence {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn the_structured_list_rides_beside_the_text_signature_without_moving_it() {
        let diagnostics = cascade_diagnostics();
        let command = "bun run test:rust";
        let with = main_compile_evidence(
            true,
            command,
            Some(101),
            Some(&parsed_with("nextest", &diagnostics)),
            NEXTEST_CASCADE,
        )
        .unwrap();
        let without =
            main_compile_evidence(true, command, Some(101), None, NEXTEST_CASCADE).unwrap();
        let (with, without) = (stored(&with), stored(&without));
        let failure = with
            .failure()
            .expect("the relayed text reconciles with its footer");
        assert_eq!(Some(failure.clone()), without.failure());
        assert_eq!(
            failure.targets,
            CompileTargets::from([("cairn-core".into(), [CompileTarget::Lib].into())])
        );
        let StoredCompileEvidence::Failed {
            diagnostics: kept, ..
        } = &with
        else {
            panic!("a failed record");
        };
        assert_eq!(kept, &diagnostics);
        assert!(kept[0].secondary.contains(&RustcSpan {
            file: "src-tauri/os/cairn-domain/src/lib.rs".into(),
            line: 2,
            label: Some("function defined here".into()),
        }));
    }

    #[test]
    fn the_opaque_external_host_check_explicitly_enables_compile_evidence() {
        use cairn_common::executor_protocol::CellCommandClass;

        let config = include_str!("../../../../.cairn/config.yaml");
        let (settings, _) = cairn_config::project_settings::parse_project_settings(config).unwrap();
        let contract = cairn_config::project_settings::checks_contract_from(settings).unwrap();
        let check = &contract.checks["external-host"];
        assert!(!CellCommandClass::classify(&check.command).compiles_rust());
        assert_eq!(check.compile_evidence, Some(true));
        assert!(check.compile_evidence_enabled());
    }

    #[test]
    fn compile_evidence_distinguishes_build_errors_from_failing_tests() {
        let lint = "CAIRN_CHECK_RAW=1 bun run check:rust";
        let failed = stored(
            &main_compile_evidence(
                true,
                lint,
                Some(1),
                Some(&parsed_with("rust-lint", &cascade_diagnostics())),
                HUMAN_CASCADE,
            )
            .expect("a rust-lint-macos compile red records evidence"),
        );
        assert!(matches!(
            &failed,
            StoredCompileEvidence::Failed { diagnostics, command, .. }
                if diagnostics == &cascade_diagnostics() && command == lint
        ));
        let passed = stored(
            &main_compile_evidence(true, lint, Some(0), None, "")
                .expect("a rust-lint-macos pass records evidence"),
        );
        assert!(matches!(
            &passed,
            StoredCompileEvidence::Passed { command, .. } if command == lint
        ));

        let suite = "bun run test:rust suite -p cairn-procmem -p cairn-common --lib --no-fail-fast";
        let tests_failed: ParsedCheckResult = serde_json::from_value(serde_json::json!({
            "parser": "nextest", "passed": 3, "failed": 1, "skipped": 0, "failures": [],
        }))
        .unwrap();
        let failed = main_compile_evidence(true, suite, Some(101), None, NEXTEST_CASCADE)
            .expect("a compile red records evidence");
        assert!(stored(&failed).failure().is_some());
        assert_eq!(
            main_compile_evidence(true, suite, Some(101), Some(&tests_failed), NEXTEST_CASCADE),
            None
        );
        assert_eq!(main_compile_evidence(false, lint, Some(0), None, ""), None);
        assert_eq!(
            main_compile_evidence(false, suite, Some(101), None, NEXTEST_CASCADE),
            None
        );
    }

    #[test]
    fn a_failure_with_only_structured_diagnostics_is_recorded_but_never_a_signature() {
        assert!(compile_failure(HUMAN_CASCADE, |path| Some(path.into())).is_none());
        let json = main_compile_evidence(
            true,
            "bun run check:rust",
            Some(1),
            Some(&parsed_with("rust-lint", &cascade_diagnostics())),
            HUMAN_CASCADE,
        )
        .unwrap();
        assert!(!json.contains("fingerprint"), "{json}");
        let evidence = stored(&json);
        assert!(!evidence.has_signature());
        assert_eq!(evidence.failure(), None);
        assert!(matches!(
            &evidence,
            StoredCompileEvidence::Failed { diagnostics, targets, .. }
                if diagnostics == &cascade_diagnostics() && targets.is_empty()
        ));
        assert_eq!(
            main_compile_evidence(
                true,
                "bun run check:rust",
                Some(1),
                Some(&parsed_with("rust-lint", &[])),
                HUMAN_CASCADE,
            ),
            None
        );
    }

    #[test]
    fn a_plain_text_lane_records_exactly_the_fields_it_always_did() {
        let json =
            main_compile_evidence(true, "cargo check", Some(101), None, NEXTEST_CASCADE).unwrap();
        let mut keys = serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(&json)
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "cargo_packages",
                "command",
                "fingerprint",
                "kind",
                "targets"
            ]
        );
        assert_eq!(serde_json::to_string(&stored(&json)).unwrap(), json);
    }

    #[test]
    fn an_oversized_record_sheds_diagnostics_before_its_signature() {
        let mut big = cascade_diagnostics().remove(0);
        let many = (0..12)
            .map(|index| {
                big.message = format!("{index}{}", "x".repeat(8_000));
                big.clone()
            })
            .collect::<Vec<_>>();
        let json = main_compile_evidence(
            true,
            "bun run check:rust",
            Some(1),
            Some(&parsed_with("rust-lint", &many)),
            NEXTEST_CASCADE,
        )
        .unwrap();
        assert!(json.len() <= MAX_COMPILE_EVIDENCE_BYTES);
        let evidence = stored(&json);
        assert!(evidence.failure().is_some());
        let StoredCompileEvidence::Failed {
            diagnostics,
            diagnostics_omitted,
            ..
        } = &evidence
        else {
            panic!("a failed record");
        };
        assert!(*diagnostics_omitted > 0);
        assert_eq!(diagnostics.len() + diagnostics_omitted, many.len());
        assert_eq!(diagnostics[..], many[..diagnostics.len()]);
        let signed =
            |command: String, diagnostics: Vec<RustcDiagnostic>| StoredCompileEvidence::Failed {
                fingerprint: stored(&json).failure().map(|failure| failure.fingerprint),
                command,
                cargo_packages: Default::default(),
                targets: CompileTargets::new(),
                diagnostics,
                diagnostics_omitted: 0,
            };
        let base = serde_json::to_string(&signed(String::new(), Vec::new()))
            .unwrap()
            .len();
        let tight = "c".repeat(MAX_COMPILE_EVIDENCE_BYTES - base - 3);
        let kept = bounded_compile_evidence(signed(tight.clone(), many.clone())).unwrap();
        assert_eq!(kept.len(), MAX_COMPILE_EVIDENCE_BYTES - 3);
        assert_eq!(
            kept,
            serde_json::to_string(&signed(tight, Vec::new())).unwrap()
        );
        big.message = "x".repeat(MAX_COMPILE_EVIDENCE_BYTES);
        assert_eq!(
            main_compile_evidence(
                true,
                "bun run check:rust",
                Some(1),
                Some(&parsed_with("rust-lint", &[big])),
                HUMAN_CASCADE,
            ),
            None
        );
    }

    #[test]
    fn a_test_failure_truncation_or_unresolved_note_cannot_prove_a_compile_break() {
        let lib = "error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error";
        for output in [
            "error: test failed, to rerun pass --lib".to_string(),
            format!("… 99 characters omitted …\n{MISMATCH}{lib}"),
            format!("{MISMATCH}error: linking with cc failed\n{lib}"),
            format!(
                "{MISMATCH}{}",
                lib.replace("1 previous error", "2 previous errors")
            ),
        ] {
            assert!(compile_failure(&output, |path| Some(path.into())).is_none());
        }
        assert!(compile_failure(&format!("{MISMATCH}{lib}"), |path| {
            (!path.contains("api_client")).then(|| path.into())
        })
        .is_none());
    }
}

pub fn termination_signal(exit_code: i32) -> Option<&'static str> {
    exit_code.checked_sub(128).and_then(terminating_signal)
}

pub fn terminating_signal(signal: i32) -> Option<&'static str> {
    match signal {
        1 => Some("SIGHUP"),
        2 => Some("SIGINT"),
        9 => Some("SIGKILL"),
        15 => Some("SIGTERM"),
        _ => None,
    }
}

pub fn substrate_failure_kind(failure: &SubstrateFailure) -> CheckFailureKind {
    if matches!(
        failure.shape(),
        SubstrateFailureShape::Capacity | SubstrateFailureShape::CommandPreempted
    ) {
        CheckFailureKind::Capacity
    } else {
        CheckFailureKind::Infrastructure
    }
}

pub fn bounded_diagnostic(diagnostic: &str, budget: usize) -> String {
    let total = diagnostic.chars().count();
    if total <= budget {
        return diagnostic.to_string();
    }
    let reserved = omission_marker(total).chars().count();
    let spendable = budget.saturating_sub(reserved);
    if spendable == 0 {
        return elided_to_the_bone(diagnostic, budget);
    }
    let head = head_lines(diagnostic, INLINE_DIAGNOSTIC_HEAD_CHARS.min(spendable / 2));
    let end = tail_lines(diagnostic, spendable.saturating_sub(head.chars().count()));
    let omitted = total.saturating_sub(head.chars().count() + end.chars().count());
    format!("{head}{}{end}", omission_marker(omitted))
}

pub fn omission_marker(omitted: usize) -> String {
    format!("\n… {omitted} characters omitted …\n")
}

pub fn elided_to_the_bone(diagnostic: &str, budget: usize) -> String {
    if budget == 0 {
        return String::new();
    }
    format!("…{}", tail(diagnostic, budget - 1))
}

pub fn bounded_attribution(text: &str, budget: usize) -> String {
    if text.chars().count() <= budget {
        return text.to_string();
    }
    let kept: String = text.chars().take(budget.saturating_sub(1)).collect();
    format!("{kept}…")
}

pub fn head_lines(text: &str, budget: usize) -> String {
    let head: String = text.chars().take(budget).collect();
    let Some(cut) = head.rfind('\n') else {
        return head;
    };
    let kept = head[..cut].chars().count();
    if kept * 2 >= head.chars().count() {
        head[..cut].to_string()
    } else {
        head
    }
}

pub fn tail_lines(text: &str, budget: usize) -> String {
    let end = tail(text, budget);
    let Some(cut) = end.find('\n') else {
        return end;
    };
    let dropped = end[..=cut].chars().count();
    let total = end.chars().count();
    if dropped * 2 <= total && dropped < total {
        end[cut + 1..].to_string()
    } else {
        end
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NoStart {
    Substrate(SubstrateFailureShape),
    Cancelled(cairn_fleet::execution_lifetime::CancelCause),
}

#[cfg(test)]
impl NoStart {
    pub fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::Substrate(
                SubstrateFailureShape::Capacity
                    | SubstrateFailureShape::EnvironmentRetired
                    | SubstrateFailureShape::CommandPreempted
            )
        )
    }
}

pub fn no_start(reason: &cairn_common::executor_protocol::CellUnavailableReason) -> NoStart {
    use cairn_common::executor_protocol::{AdmissionRejectionReason, CellUnavailableReason};
    use NoStart::Substrate;
    use SubstrateFailureShape as Shape;
    match reason {
        CellUnavailableReason::Deadline {
            host_pressure,
            substrate,
        } => Substrate(deadline_shape(host_pressure.as_ref(), substrate.as_ref())),
        CellUnavailableReason::AdmissionRejected { reason } => Substrate(match reason {
            AdmissionRejectionReason::QueueFull => Shape::Capacity,
            AdmissionRejectionReason::Draining => Shape::Draining,
            AdmissionRejectionReason::StorageCleanupFailed => Shape::Storage,
            AdmissionRejectionReason::RequestTooLarge => Shape::NoMachine,
        }),
        CellUnavailableReason::ExecutorUnavailable => Substrate(Shape::MachineUnreachable),
        CellUnavailableReason::NoMatchingExecutor { rejected } => {
            if rejected
                .iter()
                .any(|machine| transient_placement_refusal(&machine.reason))
            {
                Substrate(Shape::Capacity)
            } else {
                Substrate(Shape::NoMachine)
            }
        }
        CellUnavailableReason::HomeCannotPlace { .. } => Substrate(Shape::NoMachine),
        CellUnavailableReason::RunnerStopping { .. } => {
            NoStart::Cancelled(cairn_fleet::execution_lifetime::CancelCause::RunnerStopping)
        }
        CellUnavailableReason::ClaimedAttemptSilent { .. } => Substrate(Shape::OutcomeUnknown),
        CellUnavailableReason::Provisioning
        | CellUnavailableReason::Checkout
        | CellUnavailableReason::Preparation
        | CellUnavailableReason::HeldScratchInput { .. }
        | CellUnavailableReason::PreparationCommandNotFound { .. } => Substrate(Shape::Preparation),
        CellUnavailableReason::SlotUnhealthy | CellUnavailableReason::ResidencySuperseded => {
            Substrate(Shape::EnvironmentRetired)
        }
        CellUnavailableReason::BuildVolumeAbsent { .. } => Substrate(Shape::BuildVolumeAbsent),
        CellUnavailableReason::BuildVolumeLost { .. } => Substrate(Shape::BuildVolumeLost),
        CellUnavailableReason::Spawn
        | CellUnavailableReason::RunnerContext
        | CellUnavailableReason::ObjectInfrastructure(_) => Substrate(Shape::Dispatch),
    }
}

pub fn infra_repair_domain(
    substrate: Option<SubstrateFailureShape>,
    kind: Option<CheckFailureKind>,
) -> InfraRepairDomain {
    if let Some(shape) = substrate {
        return match shape {
            SubstrateFailureShape::NoMachine
            | SubstrateFailureShape::Draining
            | SubstrateFailureShape::BuildVolumeAbsent => InfraRepairDomain::Fleet,
            SubstrateFailureShape::MeasurementBlind => InfraRepairDomain::Fleet,
            SubstrateFailureShape::Dispatch
            | SubstrateFailureShape::Capacity
            | SubstrateFailureShape::MachineUnreachable
            | SubstrateFailureShape::NoReachableMachine
            | SubstrateFailureShape::Preparation
            | SubstrateFailureShape::EnvironmentRetired
            | SubstrateFailureShape::Result
            | SubstrateFailureShape::OutcomeUnknown
            | SubstrateFailureShape::Storage
            | SubstrateFailureShape::RunnerFault => InfraRepairDomain::Head,
            SubstrateFailureShape::CommandPreempted => InfraRepairDomain::Head,
            SubstrateFailureShape::CommandStalled => InfraRepairDomain::HeadOnPlatform,
            SubstrateFailureShape::CommandOomKilled => InfraRepairDomain::Environment,
            SubstrateFailureShape::BuildVolumeLost => InfraRepairDomain::Environment,
        };
    }
    if kind == Some(CheckFailureKind::Infrastructure) {
        return InfraRepairDomain::Environment;
    }
    InfraRepairDomain::Head
}

pub fn transient_placement_refusal(
    reason: &cairn_common::executor_protocol::PlacementRejectionReason,
) -> bool {
    use cairn_common::executor_protocol::PlacementRejectionReason as Reason;
    match reason {
        Reason::ConnectionClosed
        | Reason::ConnectionStale { .. }
        | Reason::OfferUnanswered { .. }
        | Reason::RunnerNotListening { .. }
        | Reason::Reconnecting { .. }
        | Reason::TelemetryGap { .. }
        | Reason::TelemetryStale { .. }
        | Reason::InsufficientMemory { .. }
        | Reason::InsufficientVolume { .. }
        | Reason::ProcessDeferred(_)
        | Reason::OutrankedBy { .. }
        | Reason::NestedSandboxCapableElsewhere { .. }
        | Reason::UpdatePending { .. }
        | Reason::ModelResident { .. }
        | Reason::PipeDegraded { .. }
        | Reason::Held { .. }
        | Reason::ProvisioningTurn { .. }
        | Reason::CadenceTurn { .. }
        | Reason::WaitingForRoom { .. }
        | Reason::PeerProtocol { .. }
        | Reason::Leased { .. } => true,
        Reason::Declined { reason, .. } => {
            use cairn_common::executor_protocol::DeclineReason;
            match reason {
                DeclineReason::Capacity
                | DeclineReason::Pressure
                | DeclineReason::ProjectProvisioning
                | DeclineReason::Disk
                | DeclineReason::Unknown => true,
                DeclineReason::Constraint | DeclineReason::BuildVolumeAbsent => false,
            }
        }
        Reason::SelectorMismatch { .. }
        | Reason::PinMismatch { .. }
        | Reason::ProjectUnavailable { .. }
        | Reason::NotColocated
        | Reason::RepositoryNotTransferable { .. }
        | Reason::ExceedsMemoryCeiling { .. }
        | Reason::ExceedsExecutorMemoryBound { .. }
        | Reason::StatedFloorExceedsBudget { .. }
        | Reason::MemoryKillExcluded { .. }
        | Reason::RepeatSoloOom { .. }
        | Reason::ProcessTooLarge(_)
        | Reason::UntrustedVerdictPlatform { .. }
        | Reason::Drained
        | Reason::BuildVolumeAbsent { .. }
        | Reason::RoleExcluded { .. }
        | Reason::ExplicitExecutorRequired { .. }
        | Reason::NotPublishEligible { .. }
        | Reason::AvoidedInfrastructure
        | Reason::PreparationToolchainMissing { .. }
        | Reason::GithubCredentialMissing { .. }
        | Reason::PreparationRefused { .. }
        | Reason::BuildPrerequisitesMissing { .. }
        | Reason::FenceUnavailable { .. }
        | Reason::BucketProjectionIsolationUnavailable
        | Reason::AbsenceExpired { .. } => false,
    }
}

pub fn deadline_shape(
    host_pressure: Option<&cairn_common::executor_protocol::HostPressureEvidence>,
    substrate: Option<&cairn_common::executor_protocol::ExecutorSubstrateEvidence>,
) -> SubstrateFailureShape {
    use cairn_common::executor_protocol::HostPressureCondition;
    use cairn_fleet::placement::{pressure_relieves_itself, substrate_is_working};
    let working = substrate.is_some_and(|evidence| substrate_is_working(evidence.state));
    let relieving = host_pressure.is_some_and(pressure_relieves_itself);
    if working || relieving {
        return SubstrateFailureShape::Capacity;
    }
    if let Some(evidence) = substrate {
        return stalled_substrate_shape(evidence.state);
    }
    match host_pressure {
        Some(evidence)
            if evidence
                .conditions
                .iter()
                .any(|condition| matches!(condition, HostPressureCondition::DiskFree { .. })) =>
        {
            SubstrateFailureShape::Storage
        }
        _ => SubstrateFailureShape::MachineUnreachable,
    }
}

pub fn stalled_substrate_shape(
    state: cairn_common::executor_protocol::ExecutorSubstrateState,
) -> SubstrateFailureShape {
    use cairn_common::executor_protocol::ExecutorSubstrateState as State;
    match state {
        State::Draining => SubstrateFailureShape::Draining,
        State::ConnectedStalled => SubstrateFailureShape::MachineUnreachable,
        State::PermanentRefusal => SubstrateFailureShape::Dispatch,
        State::GenerationHeld => SubstrateFailureShape::MachineUnreachable,
        State::ExecutionRunning
        | State::SupervisorSpawning
        | State::SupervisorRespawning
        | State::ProtocolAttaching
        | State::InitialStorageSweep
        | State::StorageAccounting
        | State::DispatchPreparing
        | State::SlotAdoption
        | State::CapacityBusy
        | State::KernelWait => SubstrateFailureShape::Capacity,
    }
}

pub const SUBSTRATE_FAILURE_CONSEQUENCE: &str = "This is a failure inside Cairn, not a result about your change: no verdict was recorded, and the check runs again the next time checks run.";

pub const SUBSTRATE_AGENT_MESSAGE_CHARS: usize = 1_445;

pub const INLINE_DIAGNOSTIC_HEAD_CHARS: usize = 240;

pub const CAPACITY_ATTRIBUTION_CHARS: usize = 120;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SubstrateFailure {
    pub shape: SubstrateFailureShape,
    pub placement_refused: bool,
    pub diagnostic: String,
    pub build_service_implicated: bool,
    pub waited_on: Option<String>,
    pub elapsed_ms: Option<i64>,
    pub placement: Option<Box<cairn_fleet::execution_lifetime::CellPlacement>>,
    pub provenance: Option<Box<cairn_common::executor_protocol::CellExecutionMeta>>,
}

impl SubstrateFailure {
    pub fn new(shape: SubstrateFailureShape, diagnostic: impl Into<String>) -> Self {
        Self {
            shape,
            placement_refused: false,
            diagnostic: diagnostic.into(),
            build_service_implicated: false,
            waited_on: None,
            elapsed_ms: None,
            provenance: None,
            placement: None,
        }
    }

    pub fn on_machine(mut self, placement: cairn_fleet::execution_lifetime::CellPlacement) -> Self {
        self.placement = Some(Box::new(placement));
        self
    }

    pub fn placement(&self) -> Option<&cairn_fleet::execution_lifetime::CellPlacement> {
        self.placement.as_deref()
    }

    pub fn lead(&self) -> std::borrow::Cow<'static, str> {
        match (&self.placement, self.shape) {
            (Some(placement), SubstrateFailureShape::MachineUnreachable) => format!(
                "Cairn lost contact with {}, the machine running this check.",
                placement.name
            )
            .into(),
            _ => self.shape.lead().into(),
        }
    }

    pub fn ran_as(
        mut self,
        provenance: cairn_common::executor_protocol::CellExecutionMeta,
    ) -> Self {
        self.provenance = Some(Box::new(provenance));
        self
    }

    pub fn provenance(&self) -> Option<&cairn_common::executor_protocol::CellExecutionMeta> {
        self.provenance.as_deref()
    }

    pub fn lasted(&mut self, elapsed: std::time::Duration) {
        self.elapsed_ms = Some(i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX));
    }

    pub fn elapsed_ms(&self) -> Option<i64> {
        self.elapsed_ms
    }

    pub fn name_the_wait(&mut self, waited_on: &str) {
        self.waited_on = Some(waited_on.to_string());
    }

    pub fn waited_on(&self) -> Option<&str> {
        self.waited_on.as_deref()
    }

    pub fn implicating_build_service(mut self) -> Self {
        self.build_service_implicated = true;
        self
    }

    pub fn build_service_implicated(&self) -> bool {
        self.build_service_implicated
    }

    pub fn agent_message(&self) -> String {
        let explanation = match &self.waited_on {
            Some(waited_on) => format!(
                "{} {}. {SUBSTRATE_FAILURE_CONSEQUENCE}",
                self.lead(),
                bounded_attribution(waited_on, CAPACITY_ATTRIBUTION_CHARS)
            ),
            None => format!("{} {SUBSTRATE_FAILURE_CONSEQUENCE}", self.lead()),
        };
        let prefix = format!("{explanation}\nFailing step:\n");
        let budget = SUBSTRATE_AGENT_MESSAGE_CHARS.saturating_sub(prefix.chars().count());
        format!("{prefix}{}", bounded_diagnostic(&self.diagnostic, budget))
    }

    pub fn diagnostic(&self) -> &str {
        &self.diagnostic
    }

    pub fn shape(&self) -> SubstrateFailureShape {
        self.shape
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CheckExecutionFailure {
    BaseCompileHeld(String),
    LeftRunning(cairn_fleet::execution_lifetime::LeftRunningAttempt),
    Process(String),
    Substrate(SubstrateFailure),
    Suppressed(Box<SuppressedCheck>),
    NotPlaceable(String),
    UnknownExecutorName(String),
    ConfigUnreadable(String),
    Cancelled(cairn_fleet::execution_lifetime::CancelCause),
}

impl CheckExecutionFailure {
    pub fn substrate(shape: SubstrateFailureShape, diagnostic: impl Into<String>) -> Self {
        Self::Substrate(SubstrateFailure::new(shape, diagnostic))
    }
}

impl From<String> for CheckExecutionFailure {
    fn from(error: String) -> Self {
        Self::Process(error)
    }
}

pub fn append_sandbox_denial_evidence(
    output: &mut String,
    denials: &[cairn_common::executor_protocol::SandboxDenialEvidence],
) {
    for evidence in denials {
        if !output.is_empty() {
            output.push_str("\n\n");
        }
        let scope = match &evidence.denial {
            cairn_common::executor_protocol::SandboxDenial::Path(path) => {
                format!("path={path}")
            }
            cairn_common::executor_protocol::SandboxDenial::Command => "scope=command".to_string(),
        };
        output.push_str(&format!(
            "Cairn sandbox denial evidence: operation={}, {scope}, command={}, stream={}",
            evidence.operation.as_deref().unwrap_or("unknown"),
            evidence.command,
            evidence.stream_id,
        ));
    }
}

pub fn append_tracked_modification_evidence(
    output: &mut String,
    evidence: Option<&cairn_common::executor_protocol::TrackedModificationEvidence>,
    cleanup_failed: bool,
) {
    let Some(evidence) = evidence else { return };
    if !output.is_empty() {
        output.push_str("\n\n");
    }

    let discard = if cleanup_failed || evidence.index_restore_failure.is_some() {
        "checkout cleanup was not verified"
    } else {
        "changes were discarded"
    };
    output.push_str(&format!(
        "note: check modified tracked paths: {} ({} files, +{} -{}); {discard}",
        evidence.paths.join(", "),
        evidence.files_changed,
        evidence.lines_added,
        evidence.lines_deleted,
    ));
    if let Some(failure) = &evidence.index_restore_failure {
        output.push_str(&format!("\nnote: {failure}"));
    }
}

pub fn append_unsettled_check_batch_evidence(
    output: &mut String,
    evidence: Option<&cairn_common::executor_protocol::TrackedModificationEvidence>,
) {
    let Some(evidence) = evidence else { return };
    output.push_str(&format!(
        "\n\nThe check batch modified tracked paths; checkout cleanup was not verified: {}",
        evidence.paths.join(", ")
    ));
    if let Some(failure) = &evidence.index_restore_failure {
        output.push_str(&format!("\n{failure}"));
    }
}

pub fn check_checkout_settlement(
    output: &mut String,
    exit_code: Option<i32>,
    metadata: &cairn_common::executor_protocol::CellExecutionMeta,
) -> Result<(), CheckExecutionFailure> {
    let Some(settlement) = &metadata.checkout_settlement else {
        return Ok(());
    };
    let notes = settlement.notes().join("\n");
    if settlement.has_failure() {
        let exit = exit_code.map_or_else(
            || "without an exit code".into(),
            |code| format!("with exit code {code}"),
        );
        return Err(CheckExecutionFailure::Substrate(
            SubstrateFailure::new(
                SubstrateFailureShape::Result,
                format!("Check command finished {exit}, but its checkout did not settle.\n\n{output}\n\n{notes}"),
            )
            .ran_as(metadata.clone()),
        ));
    }
    if !notes.is_empty() {
        output.push_str("\n\n");
        output.push_str(&notes);
    }
    Ok(())
}

pub fn stopped_command_failure(
    stop: &cairn_common::executor_protocol::CommandStop,
    output: &str,
    provenance: cairn_common::executor_protocol::CellExecutionMeta,
    account: &cairn_fleet::execution_lifetime::CellAccount,
) -> CheckExecutionFailure {
    let failure = match stop {
        cairn_common::executor_protocol::CommandStop::Silent { .. } => SubstrateFailure::new(
            SubstrateFailureShape::CommandStalled,
            format!(
                "stopped by its executor: {}. The process tree it left, if any, is listed under Stopped commands on the executor's page.

{output}",
                stop.describe()
            ),
        ),
        cairn_common::executor_protocol::CommandStop::Cancelled
        | cairn_common::executor_protocol::CommandStop::ExecutorStopping { .. } => {
            match cancelled_check(cancel_cause(account)) {
                CheckExecutionFailure::Substrate(failure) => failure,
                cancelled => return cancelled,
            }
        }
        cairn_common::executor_protocol::CommandStop::OomKilled { .. } => SubstrateFailure::new(
            SubstrateFailureShape::CommandOomKilled,
            format!("{}.\n\n{output}", capitalized(&stop.describe())),
        ),
    };
    CheckExecutionFailure::Substrate(failure.ran_as(provenance))
}

pub fn capitalized(text: &str) -> String {
    let mut chars = text.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

pub fn cancel_cause(
    account: &cairn_fleet::execution_lifetime::CellAccount,
) -> cairn_fleet::execution_lifetime::CancelCause {
    account
        .cancel_cause
        .clone()
        .unwrap_or(cairn_fleet::execution_lifetime::CancelCause::Unrecorded)
}

pub fn cancelled_check(
    cause: cairn_fleet::execution_lifetime::CancelCause,
) -> CheckExecutionFailure {
    match cause {
        cairn_fleet::execution_lifetime::CancelCause::Preempted(preemption) => {
            CheckExecutionFailure::Substrate(SubstrateFailure::new(
                SubstrateFailureShape::CommandPreempted,
                format!("{}.", capitalized(&preemption.sentence())),
            ))
        }
        cause => CheckExecutionFailure::Cancelled(cause),
    }
}

pub fn check_result_from_cell_outcome(
    outcome: CellOutcome,
    account: &cairn_fleet::execution_lifetime::CellAccount,
    now_unix_ms: fn() -> u64,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    match (
        outcome_result(outcome, account, now_unix_ms),
        &account.placement,
    ) {
        (Err(CheckExecutionFailure::Substrate(failure)), Some(placement)) => Err(
            CheckExecutionFailure::Substrate(failure.on_machine(placement.clone())),
        ),
        (result, _) => result,
    }
}

fn outcome_result(
    outcome: CellOutcome,
    account: &cairn_fleet::execution_lifetime::CellAccount,
    now_unix_ms: fn() -> u64,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    if let Some(attempt) = account.left_running.clone() {
        return Err(CheckExecutionFailure::LeftRunning(attempt));
    }
    match outcome {
        CellOutcome::Completed {
            exit_code,
            mut output,
            timed_out,
            metadata,
            mutation_delta,
            sandbox_denials,
            tracked_modifications,
            ..
        } => {
            let duration_ms = metadata
                .duration_ms
                .map(|duration| i64::try_from(duration).unwrap_or(i64::MAX));
            append_sandbox_denial_evidence(&mut output, &sandbox_denials);
            append_tracked_modification_evidence(
                &mut output,
                tracked_modifications.as_ref(),
                metadata
                    .checkout_settlement
                    .as_ref()
                    .is_some_and(|settlement| settlement.cleanup_failure.is_some()),
            );
            check_checkout_settlement(&mut output, exit_code, &metadata)?;
            if let Some(stop) = metadata.stop.clone() {
                return Err(stopped_command_failure(&stop, &output, metadata, account));
            }
            if let Some(delta) = mutation_delta {
                return Err(CheckExecutionFailure::substrate(
                    SubstrateFailureShape::Result,
                    format!(
                        "cell produced mutation delta {} based on {}",
                        delta.delta_commit, delta.base_commit
                    ),
                ));
            }
            Ok(CheckExecResult {
                unapplied_changes: tracked_modifications
                    .map(|evidence| evidence.paths)
                    .unwrap_or_default(),
                exit_code,
                output,
                timed_out,
                duration_ms,
                provenance: Some(metadata),
                publication: None,
            })
        }
        CellOutcome::FailedAfterExecution { diagnostic, .. } => {
            Err(CheckExecutionFailure::substrate(
                SubstrateFailureShape::Result,
                format!("the command ran, but its result could not be reported: {diagnostic}"),
            ))
        }
        CellOutcome::Unavailable {
            reason:
                cairn_common::executor_protocol::CellUnavailableReason::Deadline {
                    host_pressure,
                    substrate: Some(substrate),
                },
            diagnostic,
        } => {
            let now = now_unix_ms();
            let mut facts = vec![format!(
                "substrate={:?}, lastProgressAge={}ms",
                substrate.state,
                now.saturating_sub(substrate.last_progress_unix_ms)
            )];
            if let Some(depth) = substrate.queue_depth {
                facts.push(format!("queueDepth={depth}"));
            }
            if let Some(position) = substrate.queue_position {
                facts.push(format!("queuePosition={position}"));
            }
            if let Some(active) = substrate.active_cell_count {
                facts.push(format!("activeSlots={active}"));
            }
            if let Some(started) = substrate.oldest_running_started_at_unix_ms {
                facts.push(format!(
                    "oldestRunningAge={}ms",
                    now.saturating_sub(started)
                ));
            }
            let shape = deadline_shape(host_pressure.as_ref(), Some(&substrate));
            if let Some(pressure) = host_pressure {
                facts.push(format!("hostPressure={pressure:?}"));
            }
            Err(CheckExecutionFailure::substrate(
                shape,
                format!("build-slot deadline ({}) — {diagnostic}", facts.join(", ")),
            ))
        }
        CellOutcome::Unavailable { reason, diagnostic } => match no_start(&reason) {
            NoStart::Cancelled(cause) => Err(CheckExecutionFailure::Cancelled(cause)),
            NoStart::Substrate(shape) => {
                let shape = match (shape, &account.placement) {
                    (SubstrateFailureShape::MachineUnreachable, None) => {
                        SubstrateFailureShape::NoReachableMachine
                    }
                    (shape, _) => shape,
                };
                let diagnostic = if let cairn_common::executor_protocol::CellUnavailableReason::NoMatchingExecutor { rejected } = &reason {
                    let transient = rejected.iter()
                        .filter(|machine| transient_placement_refusal(&machine.reason))
                        .map(|machine| format!("{} ({})", machine.executor_name, machine.reason.describe()))
                        .collect::<Vec<_>>()
                        .join("; ");
                    if transient.is_empty() {
                        format!("NoMatchingExecutor: {diagnostic}")
                    } else {
                        format!("This check will be retried: temporarily unavailable machines: {transient}.\n{diagnostic}")
                    }
                } else if matches!(
                    reason,
                    cairn_common::executor_protocol::CellUnavailableReason::ClaimedAttemptSilent { .. }
                ) {
                    diagnostic
                } else {
                    format!("{reason:?}: {diagnostic}")
                };
                let mut failure = SubstrateFailure::new(shape, diagnostic);
                failure.placement_refused = matches!(
                    reason,
                    cairn_common::executor_protocol::CellUnavailableReason::NoMatchingExecutor { .. }
                );
                Err(CheckExecutionFailure::Substrate(failure))
            }
        },
        CellOutcome::StorageFailure {
            stage,
            kind,
            diagnostic,
            evidence,
            ..
        } => Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::Storage,
            match evidence {
                Some(evidence) => format!("{}: {diagnostic}", evidence.describe()),
                None => format!("storage failure ({stage:?}/{kind:?}): {diagnostic}"),
            },
        )),
        CellOutcome::Cancelled { .. } => Err(cancelled_check(cancel_cause(account))),
    }
}

#[cfg(test)]
mod cell_tests;

use crate::check_parsers::{
    reported_test, stream_tail, ParsedCheckResult, ReportedTest, RUST_LINT_PARSER,
};
use cairn_common::executor_protocol::ProjectCapability;
use cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER;

// WHY: the marker line shape is written by `nonDiagnosticFailureMessage` and
// `prerequisiteFailureReport` in scripts/lib/rust-process-outcome.ts.
pub fn producer_failure_marker(
    lines: &[&str],
    exit_code: Option<i32>,
) -> Option<(usize, CheckFailureKind)> {
    lines.windows(2).enumerate().find_map(|(index, pair)| {
        if pair[1] != "Cause (verbatim):" {
            return None;
        }
        let (prefix, kind) = [
            ("CAIRN_ENVIRONMENT_EXIT: ", CheckFailureKind::Environment),
            ("CAIRN_UNCLASSIFIED_EXIT: ", CheckFailureKind::Unclassified),
            ("CAIRN_SELECTION_EXIT: ", CheckFailureKind::Selection),
            ("CAIRN_PREREQUISITE_EXIT: ", CheckFailureKind::Prerequisite),
        ]
        .into_iter()
        .find(|(prefix, _)| pair[0].starts_with(prefix))?;
        let (_, after_exited) = pair[0][prefix.len()..].split_once(" exited ")?;
        let (stated, _host) = after_exited.split_once(" on ")?;
        if kind == CheckFailureKind::Prerequisite && stated.parse::<i32>().ok() != exit_code {
            return None;
        }
        Some((index, kind))
    })
}

pub fn attach_executor_provenance(
    classification: &mut Option<FailureClassification>,
    executor_id: Option<&str>,
) {
    let Some(classification) = classification.as_mut() else {
        return;
    };
    if matches!(
        classification.kind,
        CheckFailureKind::Infrastructure
            | CheckFailureKind::Environment
            | CheckFailureKind::Unclassified
            | CheckFailureKind::Selection
            | CheckFailureKind::Prerequisite
    ) {
        if let Some(executor_id) = executor_id.filter(|id| !id.is_empty()) {
            classification
                .reason
                .push_str(&format!("{EXECUTOR_PROVENANCE} `{executor_id}`"));
        }
    }
}

pub const EXECUTOR_PROVENANCE: &str = " on executor";

pub fn without_executor_provenance(reason: &str) -> &str {
    reason
        .rsplit_once(EXECUTOR_PROVENANCE)
        .filter(|(_, machine)| {
            machine
                .strip_prefix(" `")
                .and_then(|rest| rest.strip_suffix('`'))
                .is_some_and(|name| !name.contains('`'))
        })
        .map_or(reason, |(reason, _)| reason)
}

pub const OUTPUT_TAIL_CHARS: usize = 4_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureClassification {
    pub kind: CheckFailureKind,
    pub reason: String,
    pub evidence_line: Option<usize>,
    pub cache_corruption: bool,
    pub implied_requirement: Option<ImpliedRequirement>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImpliedRequirement {
    pub capability: ProjectCapability,
    pub repository: Option<String>,
}

pub fn failure_cause_and_evidence(
    substrate: Option<&SubstrateFailure>,
    classification: Option<&FailureClassification>,
    output: &str,
) -> (String, String) {
    if let Some(substrate) = substrate {
        let step = substrate
            .diagnostic()
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap_or_default();
        return (
            format!("substrate:{:?}", substrate.shape()),
            step.to_string(),
        );
    }
    let Some(classification) = classification else {
        return (String::new(), String::new());
    };
    let evidence = classification
        .evidence_line
        .and_then(|index| output.lines().nth(index))
        .unwrap_or_default();
    (
        without_executor_provenance(&classification.reason).to_string(),
        evidence.to_string(),
    )
}

pub fn classify_check_failure(
    command: &str,
    exit_code: Option<i32>,
    timed_out: bool,
    spawn_error: bool,
    parsed: Option<&ParsedCheckResult>,
    output: &str,
) -> Option<FailureClassification> {
    if exit_code == Some(0) {
        return None;
    }
    if spawn_error {
        return Some(FailureClassification {
            kind: CheckFailureKind::SpawnError,
            reason: "Cairn: check process failed to spawn".to_string(),
            evidence_line: None,
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    if timed_out {
        return Some(FailureClassification {
            kind: CheckFailureKind::TimedOut,
            reason: "Cairn: check exceeded its timeout budget".to_string(),
            evidence_line: None,
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    if exit_code.is_none() {
        return Some(FailureClassification {
            kind: CheckFailureKind::Killed,
            reason: "Cairn: check process died without an exit code".to_string(),
            evidence_line: None,
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    // WHY: Rust lint counts compiler errors as named failures; cache corruption still needs the evidence scan.
    if parsed.is_some_and(|result| {
        result.parser != RUST_LINT_PARSER
            && (result.failed > 0
                || result.suite_failures > 0
                || result.exit_is_plan_audits(exit_code))
    }) {
        return None;
    }

    let mut names_a_failing_test = false;
    let lines: Vec<&str> = output
        .lines()
        .map(|line| {
            if line.trim_start().starts_with(RESULT_ARTIFACT_JSON_MARKER) {
                return "";
            }
            match reported_test(line) {
                Some(ReportedTest::Failed) => {
                    names_a_failing_test = true;
                    ""
                }
                Some(ReportedTest::NotFailed) => "",
                None => line,
            }
        })
        .collect();
    if names_a_failing_test && !parsed.is_some_and(|result| result.parser == RUST_LINT_PARSER) {
        return None;
    }
    // WHY: Older executors return the root launch broker's stderr instead of a structured spawn refusal.
    if exit_code == Some(1)
        && output
            .trim()
            .strip_prefix("stderr:\n")
            .is_some_and(|stderr| {
                let stderr = stderr.trim_end();
                let stderr = stderr.strip_suffix("\n\nExit code: 1").unwrap_or(stderr);
                stderr.trim() == "launch broker EOF"
            })
    {
        return Some(FailureClassification {
            kind: CheckFailureKind::Infrastructure,
            reason: "Cairn: the launch broker refused the check before its workload started"
                .to_string(),
            evidence_line: output
                .lines()
                .position(|line| line.trim() == "launch broker EOF"),
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    let cache_corruption = lines.iter().position(|line| {
        line.to_ascii_lowercase()
            .contains("memory map must have a non-zero length")
    });
    let explicit_infrastructure = (exit_code == Some(75))
        .then(|| {
            lines
                .iter()
                .position(|line| line.starts_with("CAIRN_INFRASTRUCTURE_EXIT: "))
        })
        .flatten();
    // WHY: The wrapper's handoff marker is authoritative only with its reserved exit code.
    let handoff_refused = (exit_code == Some(74))
        .then(|| {
            lines
                .iter()
                .position(|line| line.starts_with("CAIRN_HANDOFF_FAILED_EXIT: "))
        })
        .flatten();
    let producer_failure = producer_failure_marker(&lines, exit_code);
    let cache_or_sandbox_denial = lines.iter().position(|line| {
        let line = line.replace('\\', "/").to_ascii_lowercase();
        line.contains("sccache: encountered fatal error")
            || line.contains("couldn't create a temp dir")
            || (line.contains("operation not permitted (os error 1)")
                && line.contains("/build-slots/")
                && line.contains("/target/"))
    });
    let transport = lines.iter().position(|line| {
        let line = line.to_ascii_lowercase();
        line.contains("failed to send data to or receive data from server")
            || line.contains("failed client/server communication")
            || line.contains("failed to fill whole buffer")
            || line.contains("server looks like it shut down unexpectedly")
    });
    let abnormal_254 = (exit_code == Some(254))
        .then(|| {
            lines.iter().position(|line| {
                let line = line.to_ascii_lowercase();
                (line.contains("rustc") || line.contains("sccache"))
                    && (line.contains("exit status: 254")
                        || line.contains("exited with status 254"))
                    && (line.contains("process didn't exit successfully")
                        || line.contains("failed to execute compile")
                        || line.contains("compiler process"))
            })
        })
        .flatten();
    let missing_generated = lines.iter().position(|line| {
        let line = line.replace('\\', "/").to_ascii_lowercase();
        line.contains("target/")
            && line.contains("/build/")
            && line.contains("/out/")
            && (line.contains("couldn't read")
                || line.contains("failed to read")
                || line.contains("no such file or directory"))
    });
    let missing_toolchain = lines.iter().position(|line| {
        let line = line.trim().to_ascii_lowercase();
        ["node", "bun", "npm", "cargo"].iter().any(|program| {
            let posix_missing = line.ends_with(&format!("{program}: command not found"))
                || line.ends_with(&format!("command not found: {program}"))
                || line.ends_with(&format!("{program}: not found"));
            let shell_diagnostic = line.starts_with("sh:")
                || line.starts_with("bash:")
                || line.starts_with("zsh:")
                || line.starts_with("/bin/sh:")
                || line.contains(": line ");
            (posix_missing && shell_diagnostic)
                || (line.starts_with("/usr/bin/env:")
                    && line.contains(program)
                    && line.contains("no such file or directory"))
                || (line.starts_with(&format!("'{program}' is not recognized"))
                    && line.contains("internal or external command"))
                || (line.starts_with(&format!("the term '{program}' is not recognized"))
                    && line.contains("name of a cmdlet"))
        })
    });
    if let Some(evidence_line) = cache_corruption {
        return Some(FailureClassification {
            kind: CheckFailureKind::Infrastructure,
            reason: "Cairn: sccache cache-read corruption matched reviewed evidence".to_string(),
            evidence_line: Some(evidence_line),
            cache_corruption: true,
            implied_requirement: None,
        });
    }
    if let Some(evidence_line) = handoff_refused {
        return Some(FailureClassification {
            kind: CheckFailureKind::Infrastructure,
            reason: "Cairn: the run computed its verdict, but the executor refused its structured \
                     result, so no verdict was recorded"
                .to_string(),
            evidence_line: Some(evidence_line),
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    if let Some((evidence_line, kind)) = producer_failure {
        let reason = match kind {
            CheckFailureKind::Environment => {
                "Cairn: the executor environment is missing a required system dependency"
            }
            CheckFailureKind::Unclassified => {
                "Cairn: the Rust process failed without enough evidence to assign cause or ownership"
            }
            CheckFailureKind::Selection => "Cairn: the requested test selection matched no tests",
            CheckFailureKind::Prerequisite => {
                "Cairn: a prerequisite step failed before the suite ran, so this red is not the \
                 suite's verdict and is never reused as one"
            }
            _ => unreachable!("producer failure markers only map to typed Rust process outcomes"),
        };
        return Some(FailureClassification {
            kind,
            reason: reason.to_string(),
            evidence_line: Some(evidence_line),
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    if let Some(failure) =
        cairn_common::git_credential::credential_failure_in(lines.iter().copied())
    {
        return Some(FailureClassification {
            kind: CheckFailureKind::Infrastructure,
            reason: credential_fetch_reason(&failure, output),
            evidence_line: Some(failure.line_index),
            cache_corruption: false,
            implied_requirement: failure.is_github().then(|| ImpliedRequirement {
                capability: ProjectCapability::GithubCredential,
                repository: failure.repository.clone(),
            }),
        });
    }
    if let Some(ended) = host_ended_compile(&lines.join("\n")) {
        return Some(FailureClassification {
            kind: CheckFailureKind::Infrastructure,
            reason: format!(
                "Cairn: {}; the host ended the build and no compiler error about the code was \
                 printed, so this run is not a verdict on the tree",
                ended.describe()
            ),
            evidence_line: Some(ended.evidence_line),
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    if let Some(evidence_line) = explicit_infrastructure
        .or(cache_or_sandbox_denial)
        .or(transport)
        .or(abnormal_254)
        .or(missing_generated)
        .or(missing_toolchain)
    {
        return Some(FailureClassification {
            kind: CheckFailureKind::Infrastructure,
            reason:
                "Cairn: infrastructure/toolchain failure matched reviewed abnormal-build evidence"
                    .to_string(),
            evidence_line: Some(evidence_line),
            cache_corruption: false,
            implied_requirement: None,
        });
    }

    // WHY: Shells encode signal deaths as 128 plus the signal; crash signals remain process-owned failures.
    if let Some(signal) = exit_code.and_then(termination_signal) {
        return Some(FailureClassification {
            kind: CheckFailureKind::Killed,
            reason: format!(
                "Cairn: check process was terminated by {signal} (exit {}) before it reported \
                 a verdict",
                exit_code.unwrap_or_default()
            ),
            evidence_line: None,
            cache_corruption: false,
            implied_requirement: None,
        });
    }

    if let Some(result) = parsed.filter(|result| result.parser == "vitest") {
        // WHY: Vitest leaves JSON success true when an escaped async error fails the run without failing a test.
        let unhandled = lines
            .iter()
            .position(|line| line.to_ascii_lowercase().contains("unhandled error"));
        // WHY: Vitest puts a summary after the banner; anchor the excerpt on the error itself.
        let first_error = unhandled.and_then(|banner| {
            lines[banner + 1..]
                .iter()
                .position(|line| is_vitest_error_heading(line))
                .map(|offset| banner + 1 + offset + 1)
                .filter(|&message| message < lines.len())
        });
        let mut reason = if result.passed == 0 {
            "Cairn: Vitest failed before reporting any test assertions".to_string()
        } else {
            format!(
                "Cairn: Vitest runner failed after {} tests passed with no assertion failures",
                result.passed
            )
        };
        if unhandled.is_some() {
            reason.push_str(
                " \u{2014} an error escaped a test file after it finished; Vitest fails the run \
                 without attributing it to any test",
            );
        }
        if let Some(gap) = result.ingestion.as_ref().and_then(ingestion_gap) {
            reason.push_str(&format!("; its result is incomplete: {gap}"));
        }
        return Some(FailureClassification {
            kind: CheckFailureKind::RunnerError,
            reason,
            evidence_line: first_error.or(unhandled),
            cache_corruption: false,
            implied_requirement: None,
        });
    }

    if parsed.is_none() && crate::check_parsers::is_vitest_command(command) {
        return Some(FailureClassification {
            kind: CheckFailureKind::RunnerError,
            reason: "Cairn: Vitest exited without producing a report \u{2014} the run failed \
                     before collecting any test file"
                .to_string(),
            evidence_line: None,
            cache_corruption: false,
            implied_requirement: None,
        });
    }
    None
}

fn is_vitest_error_heading(line: &str) -> bool {
    line.contains('\u{23af}')
        && [
            "Unhandled Rejection",
            "Uncaught Exception",
            "Unhandled Error ",
        ]
        .iter()
        .any(|kind| line.contains(kind))
}

pub fn ingestion_gap(ingestion: &crate::check_evidence::Ingestion) -> Option<String> {
    let mut gaps = Vec::new();
    if ingestion.duplicate_rows > 0 {
        let first = ingestion
            .duplicate_ids
            .first()
            .map(|id| format!(" (first: `{id}`)"))
            .unwrap_or_default();
        gaps.push(format!(
            "{} row(s) repeat an earlier test identity{first}",
            ingestion.duplicate_rows
        ));
    }
    if ingestion.invalid_rows > 0 {
        gaps.push(format!(
            "{} row(s) have no identity or no terminal status",
            ingestion.invalid_rows
        ));
    }
    (!gaps.is_empty()).then(|| gaps.join("; "))
}

pub fn credential_fetch_reason(
    failure: &cairn_common::git_credential::CredentialFailure,
    output: &str,
) -> String {
    const LINE_CHARS: usize = 200;
    let what = match (&failure.repository, &failure.host) {
        (Some(repository), _) => format!("fetching git dependency `{repository}`"),
        (None, Some(host)) => format!("fetching a git dependency from `{host}`"),
        (None, None) => "fetching a git dependency".to_string(),
    };
    let line: String = failure.line.chars().take(LINE_CHARS).collect();
    let reported_as_missing_revision = output.lines().any(|line| {
        let line = line.trim_start();
        line.starts_with("revision ") && line.ends_with(" not found")
    });
    let disguise = if reported_as_missing_revision {
        "; cargo reports this as 'revision … not found', but the pin was never checked"
    } else {
        ""
    };
    let credential = match failure.host.as_deref() {
        Some("github.com") | None => "GitHub".to_string(),
        Some(host) => format!("`{host}`"),
    };
    format!(
        "Cairn: {what} failed for want of a credential (`{line}`){disguise}. This machine has \
         no usable {credential} credential, so this run is not a verdict on the tree"
    )
}

pub fn classified_output_excerpt(
    output: &str,
    classification: Option<&FailureClassification>,
    parsed: Option<&ParsedCheckResult>,
) -> String {
    let chatter = without_result_artifact_lines(output);
    let report = parsed
        .and_then(|result| result.report.as_deref())
        .filter(|report| !report.trim().is_empty());
    if classification.is_none() && report.is_none() {
        return stream_tail(&chatter, OUTPUT_TAIL_CHARS);
    }
    let mut prefix = String::new();
    if let Some(classification) = classification {
        let lines: Vec<&str> = output.lines().collect();
        let context = classification.evidence_line.map(|index| {
            let start = index.saturating_sub(2);
            let end = (index + 3).min(lines.len());
            lines[start..end].join("\n")
        });
        prefix.push_str(&classification.reason);
        if let Some(context) = context.filter(|context| !context.is_empty()) {
            prefix.push_str("\nEvidence:\n");
            prefix.push_str(&context);
        }
    }
    if let Some(report) = report {
        if !prefix.is_empty() {
            prefix.push_str("\n\n");
        }
        prefix.push_str(report.trim_end());
    }
    prefix.push_str("\n\nFinal output:\n");
    let remaining = OUTPUT_TAIL_CHARS.saturating_sub(prefix.chars().count());
    prefix.push_str(&stream_tail(&chatter, remaining));
    prefix.chars().take(OUTPUT_TAIL_CHARS).collect()
}

pub fn without_result_artifact_lines(output: &str) -> std::borrow::Cow<'_, str> {
    if !output.contains(RESULT_ARTIFACT_JSON_MARKER) {
        return std::borrow::Cow::Borrowed(output);
    }
    std::borrow::Cow::Owned(
        output
            .lines()
            .filter(|line| !line.trim_start().starts_with(RESULT_ARTIFACT_JSON_MARKER))
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

pub const NO_SUBSTRATE_DIAGNOSTIC: &str = "no substrate diagnostic recorded";

pub fn infrastructure_failure_log_line(
    check: &str,
    substrate_diagnostic: Option<&str>,
    environment: serde_json::Value,
) -> String {
    format!(
        "check infrastructure failure: {check}: {}\nenvironment: {environment}",
        substrate_diagnostic.unwrap_or(NO_SUBSTRATE_DIAGNOSTIC)
    )
}

#[cfg(test)]
pub(crate) mod git_credential_fetch_specimens;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod host_ended_compile_specimens;

pub fn tail(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        return s.to_string();
    }
    s.chars().skip(count - max_chars).collect()
}

use crate::selection::CheckPlan;

const NAMED_UNAPPLIED_PATHS: usize = 20;

pub fn fail_unapplied_fix(
    plan: &CheckPlan,
    exit: &mut Option<i32>,
    timed_out: bool,
    paths: &[String],
    output: &mut String,
) -> bool {
    if !plan.fixes || timed_out || paths.is_empty() {
        return false;
    }
    let Some(exit_code) = *exit else {
        return false;
    };
    let mut named = paths
        .iter()
        .take(NAMED_UNAPPLIED_PATHS)
        .map(|path| format!("`{path}`"))
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() > NAMED_UNAPPLIED_PATHS {
        named.push_str(&format!(
            " and {} more",
            paths.len() - NAMED_UNAPPLIED_PATHS
        ));
    }
    if !output.is_empty() {
        output.push_str("\n\n");
    }
    output.push_str(&format!(
        "`{}` fixes files, and its command (exit {exit_code}) changed {named}. The evaluated \
         commit does not contain those changes, so the check fails: they need to be committed.",
        plan.name,
    ));
    // WHY: main incidents, the compile store and the cache projection all read a failed row as a
    // nonzero exit code.
    if exit_code == 0 {
        *exit = Some(1);
    }
    true
}

pub fn nested_sandbox_lane(
    provenance: Option<&cairn_common::executor_protocol::CellExecutionMeta>,
) -> Option<String> {
    let meta = provenance?;
    meta.verdict_platform
        .as_deref()
        .filter(|platform| platform.eq_ignore_ascii_case("macos"))?;
    meta.sandbox.as_ref()?.check_lane_provenance()
}

#[derive(Debug, PartialEq, Eq)]
pub enum CapacityRetry {
    Again { backoff: std::time::Duration },
    Surface,
}

pub fn capacity_retry_decision<'a, P: 'a>(
    mut results: impl ExactSizeIterator<Item = &'a Result<P, CheckExecutionFailure>>,
    backoff: std::time::Duration,
) -> CapacityRetry {
    let wholly_capacity = results.len() != 0 && results.all(awaits_capacity_retry);
    if wholly_capacity {
        CapacityRetry::Again { backoff }
    } else {
        CapacityRetry::Surface
    }
}

pub fn awaits_capacity_retry<P>(result: &Result<P, CheckExecutionFailure>) -> bool {
    matches!(
        result,
        Err(CheckExecutionFailure::Substrate(failure))
            if !failure.placement_refused && matches!(
                failure.shape(),
                SubstrateFailureShape::Capacity
                    | SubstrateFailureShape::EnvironmentRetired
                    | SubstrateFailureShape::CommandPreempted
            )
    )
}

#[test]
fn a_refusal_that_time_cannot_relieve_surfaces_at_once() {
    assert_eq!(
        capacity_retry_decision::<()>(std::iter::empty(), std::time::Duration::from_secs(1)),
        CapacityRetry::Surface,
        "an empty outcome states no condition to retry"
    );
}
