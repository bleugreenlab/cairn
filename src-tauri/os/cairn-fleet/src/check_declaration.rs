/// Which of a check's two learned resource profiles a run is placed by
/// (`narrowMemoryClass` in docs/checks.md). Heavy is the check's own profile
/// and every run's default; narrow is proven per run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemoryClass {
    #[default]
    Heavy,
    Narrow,
}

impl MemoryClass {
    pub fn as_str(self) -> &'static str {
        match self {
            MemoryClass::Heavy => "heavy",
            MemoryClass::Narrow => "narrow",
        }
    }
}

/// The line prefix the executor writes a check's result file under.
pub const RESULT_ARTIFACT_JSON_MARKER: &str = "CAIRN_CHECK_RESULT_JSON=";

/// The structured result a runner script handed back through the executor, as
/// the last `CAIRN_CHECK_RESULT_JSON=` line of the output, when it decodes to a
/// schema this coordinator understands. The executor appends that line itself,
/// after the child exits, so the last one is the executor's and an earlier one
/// is something the command printed.
pub fn structured_artifact(output: &str) -> Option<serde_json::Value> {
    let json = output
        .lines()
        .rev()
        .find_map(|line| line.trim().strip_prefix(RESULT_ARTIFACT_JSON_MARKER))?;
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    (value.get("schemaVersion")?.as_u64()? == 1).then_some(value)
}

/// Whether the runner declared that this run selected nothing to check.
///
/// True only for a structured result whose `selection` is `"empty"`, whichever
/// runner wrote it. A missing or malformed result is not a declaration, so it
/// answers false: absence of evidence about the selection is not evidence that
/// nothing ran.
pub fn declared_empty_selection(output: &str) -> bool {
    structured_artifact(output)
        .and_then(|value| {
            value
                .get("selection")
                .and_then(|selection| selection.as_str())
                .map(|selection| selection == "empty")
        })
        .unwrap_or(false)
}

/// The memory class the runner declared it compiled (`memoryClass` in its
/// result file), which decides the profile a configured check's run teaches.
/// `None` when the result is missing, malformed, or makes no declaration.
pub fn declared_memory_class(output: &str) -> Option<MemoryClass> {
    match structured_artifact(output)?.get("memoryClass")?.as_str()? {
        "narrow" => Some(MemoryClass::Narrow),
        "heavy" => Some(MemoryClass::Heavy),
        _ => None,
    }
}

use cairn_common::{
    executor_protocol::{CellCommandClass, PlacementWorkClass},
    wire_vocabulary::CellPriority,
};
use cairn_config::project_settings::CheckCommand;
use sha2::{Digest, Sha256};

/// How much of a suite a check request asks to run.
///
/// The default is the change's own selection: a request on a branch revision
/// plans what that branch's review lane would run, against the merge-base of
/// the judged commit with its integration target, and runs only that. A
/// revision its target already contains has no change to select from, so it
/// runs the whole suite, as does a request that names `Full`. The planner's
/// own widening (a check whose inputs the change misses, a placeholder it
/// cannot narrow) still lands on the whole suite, by the plan's decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RequestedSelection {
    #[default]
    Related,
    Full,
}

impl RequestedSelection {
    /// The stored form: `None` for the default, so a row filed before the
    /// column existed reads as the default it was filed under.
    pub fn stored(self) -> Option<&'static str> {
        match self {
            Self::Related => None,
            Self::Full => Some("full"),
        }
    }

    pub fn from_stored(stored: Option<&str>) -> Self {
        match stored {
            Some("full") => Self::Full,
            _ => Self::Related,
        }
    }
}

pub fn configured_check_resource_key(name: &str, check: &CheckCommand) -> String {
    fn field(hasher: &mut Sha256, value: &str) {
        hasher.update(value.len().to_be_bytes());
        hasher.update(value.as_bytes());
    }
    fn option(hasher: &mut Sha256, value: Option<&str>) {
        field(hasher, value.unwrap_or("<none>"));
    }
    fn strings(hasher: &mut Sha256, values: Option<&[String]>) {
        let mut values = values.unwrap_or_default().to_vec();
        values.sort();
        field(hasher, &values.len().to_string());
        for value in values {
            field(hasher, &value);
        }
    }

    let mut hasher = Sha256::new();
    field(&mut hasher, "check-resource-v1");
    field(&mut hasher, name);
    field(&mut hasher, &check.command);
    strings(&mut hasher, check.impact.as_deref());
    field(&mut hasher, check.policy.as_str());
    field(&mut hasher, check.when.as_str());
    field(&mut hasher, check.resource_class.as_str());
    option(
        &mut hasher,
        check.timeout.map(|value| value.to_string()).as_deref(),
    );
    if let Some(selector) = check.executor.as_ref() {
        field(&mut hasher, "executor");
        option(&mut hasher, selector.name.as_deref());
        option(&mut hasher, selector.os.as_deref());
        strings(&mut hasher, Some(&selector.required_toolchains));
    } else {
        field(&mut hasher, "no-executor");
    }
    format!("{:x}", hasher.finalize())
}
/// The placement class a check batch of this priority is. One answer, read by
/// the request this module builds and by every caller that asks placement's
/// eligibility question before a request exists.
pub fn check_placement_work_class(
    priority: CellPriority,
) -> cairn_common::executor_protocol::PlacementWorkClass {
    match priority {
        CellPriority::ReviewCheck => PlacementWorkClass::ReviewChecks,
        CellPriority::WriteCheck | CellPriority::AgentInteractive => {
            PlacementWorkClass::WriteChecks
        }
    }
}

/// The admission class of combined work, independent of request construction.
pub fn heaviest_command_class(
    classes: impl IntoIterator<Item = CellCommandClass>,
) -> CellCommandClass {
    fn weight(class: CellCommandClass) -> u8 {
        match class {
            CellCommandClass::Other => 0,
            CellCommandClass::Typecheck => 1,
            CellCommandClass::Vitest => 2,
            CellCommandClass::Build => 3,
            CellCommandClass::ReleaseBuild | CellCommandClass::CargoCheck => 4,
            CellCommandClass::CargoClippy => 5,
            CellCommandClass::CargoTest => 6,
        }
    }
    classes
        .into_iter()
        .max_by_key(|class| weight(*class))
        .unwrap_or_default()
}

/// What an ad-hoc Rust compile's crate graph proves about its memory class.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompileClosure {
    Narrow,
    Reaches(String),
    Unprovable,
}

impl CompileClosure {
    pub fn memory_class(&self) -> MemoryClass {
        match self {
            Self::Narrow => MemoryClass::Narrow,
            Self::Reaches(_) | Self::Unprovable => MemoryClass::Heavy,
        }
    }
}

/// The command line a batch item runs, as placement classifies and keys it.
pub fn item_command(item: &cairn_common::executor_protocol::ProcessBatchItem) -> String {
    std::iter::once(item.program.as_str())
        .chain(item.args.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}

pub const CHECK_RUNNER_INPUTS_ENV: &str = "CAIRN_CHECK_RUNNER_INPUTS";

use cairn_common::executor_protocol::{
    CellRequest, ProcessBatch, ProcessBatchFile, ProcessBatchItem, ProcessSandboxMode,
};

pub const BASE_CONTENT_CONTENT_ENV: &str = "CAIRN_CHECK_BASE_CONTENT_CONTENT";
pub const CHANGED_FILES_CONTENT_ENV: &str = "CAIRN_CHECK_CHANGED_FILES_CONTENT";
pub const LINT_BASELINE_CONTENT_ENV: &str = "CAIRN_CHECK_LINT_BASELINE_CONTENT";
pub const LINT_BASELINE_ENV: &str = "CAIRN_CHECK_LINT_BASELINE";

pub fn default_check_compile_env(env: &mut Vec<(String, String)>) {
    const CARGO_INCREMENTAL: &str = "CARGO_INCREMENTAL";
    if !env.iter().any(|(key, _)| key == CARGO_INCREMENTAL) {
        env.push((CARGO_INCREMENTAL.to_string(), "0".to_string()));
    }
}

pub const CHECK_CONTENT_TRANSPORTS: [(&str, &str); 3] = [
    (CHANGED_FILES_CONTENT_ENV, "CAIRN_CHECK_CHANGED_FILES"),
    (BASE_CONTENT_CONTENT_ENV, "CAIRN_CHECK_BASE_CONTENT"),
    (LINT_BASELINE_CONTENT_ENV, LINT_BASELINE_ENV),
];

// WHY: macOS sandboxes do not nest; declared checks keep the branch credential boundary without the agent fence.
pub const CHECK_CADENCE_SANDBOX_MODE: ProcessSandboxMode = ProcessSandboxMode::BranchCode;
pub const WRITE_CHECK_SILENCE_BOUND_MS: u64 = 15 * 60 * 1_000;
pub const REVIEW_CHECK_SILENCE_BOUND_MS: u64 = 30 * 60 * 1_000;

pub fn check_batch_containment(
    request: &CellRequest,
) -> Option<cairn_common::executor_protocol::WorkloadEnvelope> {
    request
        .executor
        .as_ref()
        .and_then(|selector| selector.containment.clone())
}

pub fn verdict_process_batch(
    request: &CellRequest,
    process: ProcessBatchItem,
    runner_context_id: Option<String>,
) -> ProcessBatch {
    check_process_batch(
        vec![process],
        runner_context_id,
        check_batch_containment(request),
        REVIEW_CHECK_SILENCE_BOUND_MS,
    )
}

pub fn check_process_batch(
    mut items: Vec<ProcessBatchItem>,
    runner_context_id: Option<String>,
    containment: Option<cairn_common::executor_protocol::WorkloadEnvelope>,
    silence_bound_ms: u64,
) -> ProcessBatch {
    let mut files: Vec<ProcessBatchFile> = Vec::new();
    for item in &mut items {
        // WHY: The executor protocol uses zero for an unbounded process; only silence ends a live check.
        item.timeout_ms = 0;
        item.silence_bound_ms = silence_bound_ms;
        default_check_compile_env(&mut item.env);
        for (content_env, file_env) in CHECK_CONTENT_TRANSPORTS {
            if let Some(index) = item.env.iter().position(|(key, _)| key == content_env) {
                let (_, contents) = item.env.remove(index);
                if !files.iter().any(|file| file.env == file_env) {
                    files.push(ProcessBatchFile {
                        env: file_env.to_string(),
                        contents,
                    });
                }
            }
        }
    }
    ProcessBatch {
        grant_widening: None,
        preview: None,
        files,
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        containment,
        sandbox_mode: CHECK_CADENCE_SANDBOX_MODE,
        timeout_bases: Vec::new(),
        items,
        runner_context_id,
        execution_residency: None,
        node_scratch: None,
    }
}
