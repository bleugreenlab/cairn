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

pub const RESULT_ARTIFACT_JSON_MARKER: &str = "CAIRN_CHECK_RESULT_JSON=";

pub fn structured_artifact(output: &str) -> Option<serde_json::Value> {
    let json = output
        .lines()
        .rev()
        .find_map(|line| line.trim().strip_prefix(RESULT_ARTIFACT_JSON_MARKER))?;
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    (value.get("schemaVersion")?.as_u64()? == 1).then_some(value)
}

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RequestedSelection {
    #[default]
    Related,
    Full,
}

impl RequestedSelection {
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
        bucket_projection: None,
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

#[cfg(test)]
mod batch_contract_tests {
    use super::*;
    use crate::testing::{batch_envelope, provenance_request};
    use cairn_common::executor_protocol::{ExecutorSelector, ProcessBatchExecution};

    #[test]
    fn a_check_batch_carries_the_envelope_it_was_placed_on() {
        use cairn_common::executor_protocol::EdgeId;

        let envelope = batch_envelope(EdgeId::BatchSpawnFilesystemConfined);
        let mut request = provenance_request();
        request.executor = Some(ExecutorSelector {
            containment: Some(envelope.clone()),
            ..ExecutorSelector::default()
        });

        assert_eq!(
            check_batch_containment(&request),
            Some(envelope.clone()),
            "the envelope placement matched on is the one the batch carries"
        );
        let batch = check_process_batch(
            Vec::new(),
            Some("ctx".into()),
            check_batch_containment(&request),
            WRITE_CHECK_SILENCE_BOUND_MS,
        );
        assert_eq!(
            batch.containment,
            Some(envelope),
            "the check adapter must not drop a non-empty envelope"
        );
    }

    #[test]
    fn a_check_batch_without_an_envelope_is_unchanged() {
        let mut request = provenance_request();
        request.executor = Some(ExecutorSelector {
            os: Some("macos".into()),
            ..ExecutorSelector::default()
        });
        assert_eq!(check_batch_containment(&request), None);

        let batch = check_process_batch(
            Vec::new(),
            Some("ctx".into()),
            check_batch_containment(&request),
            WRITE_CHECK_SILENCE_BOUND_MS,
        );
        assert_eq!(batch.containment, None);
    }

    #[test]
    fn check_batches_materialize_content_environment() {
        let item = ProcessBatchItem {
            verdict_target: None,
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission: None,
            header: "protocol".into(),
            stream_id: "protocol".into(),
            execution: ProcessBatchExecution::Direct,
            program: "true".into(),
            args: Vec::new(),
            env: vec![
                (
                    "CAIRN_CHECK_CHANGED_FILES_CONTENT".into(),
                    "src/lib.rs".into(),
                ),
                (
                    "CAIRN_CHECK_BASE_CONTENT_CONTENT".into(),
                    "{\"src/lib.rs\":\"base\"}".into(),
                ),
                ("PRESERVED".into(), "yes".into()),
            ],
            stdin: None,
            timeout_ms: 1,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            silence_bound_ms: 0,
            sandbox_mode: None,
            environment: Default::default(),
        };

        let batch = check_process_batch(vec![item], None, None, WRITE_CHECK_SILENCE_BOUND_MS);
        assert_eq!(batch.files.len(), 2);
        assert_eq!(batch.files[0].env, "CAIRN_CHECK_CHANGED_FILES");
        assert_eq!(batch.files[0].contents, "src/lib.rs");
        assert_eq!(batch.files[1].env, "CAIRN_CHECK_BASE_CONTENT");
        assert_eq!(batch.files[1].contents, "{\"src/lib.rs\":\"base\"}");
        assert_eq!(
            batch.items[0].env,
            vec![
                ("PRESERVED".into(), "yes".into()),
                ("CARGO_INCREMENTAL".into(), "0".into()),
            ]
        );
    }

    fn env_only_check_item(env: Vec<(String, String)>) -> ProcessBatchItem {
        ProcessBatchItem {
            verdict_target: None,
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission: None,
            header: "compile".into(),
            stream_id: "compile".into(),
            execution: ProcessBatchExecution::Direct,
            program: "cargo".into(),
            args: vec!["check".into()],
            env,
            stdin: None,
            timeout_ms: 0,
            silence_bound_ms: 0,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            sandbox_mode: None,
            environment: Default::default(),
        }
    }

    #[test]
    fn check_process_batch_defaults_cargo_incremental_off() {
        let batch = check_process_batch(
            vec![env_only_check_item(Vec::new())],
            None,
            None,
            WRITE_CHECK_SILENCE_BOUND_MS,
        );
        assert_eq!(
            batch.items[0].env,
            vec![("CARGO_INCREMENTAL".into(), "0".into())]
        );
    }

    #[test]
    fn check_process_batch_preserves_an_explicit_cargo_incremental() {
        let batch = check_process_batch(
            vec![env_only_check_item(vec![(
                "CARGO_INCREMENTAL".into(),
                "1".into(),
            )])],
            None,
            None,
            REVIEW_CHECK_SILENCE_BOUND_MS,
        );
        assert_eq!(
            batch.items[0].env,
            vec![("CARGO_INCREMENTAL".into(), "1".into())]
        );
    }

    #[test]
    fn check_batches_discard_declared_duration_kill_budgets() {
        let item = |header: &str, timeout_ms| ProcessBatchItem {
            verdict_target: None,
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission: None,
            header: header.into(),
            stream_id: header.into(),
            execution: ProcessBatchExecution::Direct,
            program: "true".into(),
            args: Vec::new(),
            env: Vec::new(),
            stdin: None,
            timeout_ms,
            silence_bound_ms: 0,
            command_resource_identity: None,
            verdict_environment_names: Vec::new(),
            sandbox_mode: None,
            environment: Default::default(),
        };

        let batch = check_process_batch(
            vec![item("learned", 180_000), item("unmeasured", 900_000)],
            None,
            None,
            REVIEW_CHECK_SILENCE_BOUND_MS,
        );

        assert!(
            batch.items.iter().all(|item| item.timeout_ms == 0),
            "configured and learned duration bounds both lose kill authority"
        );
        assert!(batch
            .items
            .iter()
            .all(|item| item.silence_bound_ms == REVIEW_CHECK_SILENCE_BOUND_MS));
    }
}
