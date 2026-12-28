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
        // WHY: appended only when present, so every identity stored before the field existed holds.
        if let Some(arch) = selector.arch.as_deref() {
            field(&mut hasher, "arch");
            field(&mut hasher, arch);
        }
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

const VALUED_FLAGS: &[&str] = &[
    "--test",
    "--bin",
    "--example",
    "--bench",
    "--features",
    "-F",
    "--jobs",
    "-j",
    "--target",
    "--target-dir",
    "--message-format",
    "--color",
    "-E",
    "--filterset",
    "--filter-expr",
    "--status-level",
    "--final-status-level",
    "--no-tests",
    "--partition",
    "--test-threads",
    "--retries",
    "--run-ignored",
];

const SWITCHES: &[&str] = &[
    "--lib",
    "--bins",
    "--tests",
    "--examples",
    "--benches",
    "--all-targets",
    "--doc",
    "--no-run",
    "--no-fail-fast",
    "--all-features",
    "--no-default-features",
    "--locked",
    "--frozen",
    "--offline",
    "--quiet",
    "-q",
    "--verbose",
    "-v",
    "-vv",
    "--keep-going",
    "--no-capture",
    "--nocapture",
    "--ignore-default-filter",
];

const WORKSPACE_MANIFESTS: &[&str] = &[
    "src-tauri/Cargo.toml",
    "./src-tauri/Cargo.toml",
    "Cargo.toml",
];

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum Selection {
    Packages(std::collections::BTreeSet<String>),
    Workspace,
}

pub fn select_argv(words: &[&str]) -> Option<Selection> {
    parse_selection(words, SelectionPurpose::Placement)
}

#[derive(Clone, Copy)]
enum SelectionPurpose<'a> {
    Placement,
    ClassReplacement { heavy_package: Option<&'a str> },
}

fn parse_selection(words: &[&str], purpose: SelectionPurpose<'_>) -> Option<Selection> {
    if words == ["bun", "run", "check:rust"] {
        return Some(Selection::Workspace);
    }
    let cargo_test = words.starts_with(&["cargo", "test"]);
    let words_for_clippy = words.starts_with(&["cargo", "clippy"]);
    let build = words.starts_with(&["cargo", "build"]);
    let flags: &[&str] = match words {
        ["cargo", "build" | "test" | "check" | "clippy", rest @ ..] => rest,
        ["bun", "run", "test:rust", "suite", rest @ ..] => rest,
        ["bun", "run", "test:rust" | "test:rust:full", rest @ ..] => rest,
        _ => return None,
    };
    let mut packages = std::collections::BTreeSet::new();
    let mut workspace = false;
    let mut integration_test = false;
    let mut all_targets = false;
    let mut words = flags.iter().copied();
    while let Some(word) = words.next() {
        if build && !word.starts_with('-') {
            return None;
        }
        if word == "--" {
            if build {
                return None;
            }
            break;
        }
        if !word.starts_with('-') {
            continue;
        }
        let (flag, attached) = match word.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value)),
            _ => match word {
                short
                    if short.len() > 2
                        && short.is_char_boundary(2)
                        && !short.starts_with("--")
                        && short != "-vv" =>
                {
                    (&short[..2], Some(&short[2..]))
                }
                _ => (word, None),
            },
        };
        let mut value = || attached.or_else(|| words.next());
        if matches!(purpose, SelectionPurpose::ClassReplacement { .. }) {
            match flag {
                "--test" if cargo_test => integration_test = true,
                "--all-targets" if attached.is_none() => all_targets = true,
                "--test"
                | "--lib"
                | "--bins"
                | "--tests"
                | "--examples"
                | "--benches"
                | "--bin"
                | "--example"
                | "--bench"
                | "--doc"
                | "--target"
                | "--no-default-features" => return None,
                _ => {}
            }
        }
        match flag {
            "-p" | "--package" => {
                let name = value()?;
                let plain = !name.is_empty()
                    && name
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
                if !plain {
                    return None;
                }
                packages.insert(name.to_string());
            }
            "--workspace" | "--all" if attached.is_none() => workspace = true,
            "--manifest-path" => {
                if !WORKSPACE_MANIFESTS.contains(&value()?) {
                    return None;
                }
            }
            _ if VALUED_FLAGS.contains(&flag) => {
                value()?;
            }
            _ if SWITCHES.contains(&flag) && attached.is_none() => {}
            _ => return None,
        }
    }
    if let SelectionPurpose::ClassReplacement { heavy_package } = purpose {
        if words_for_clippy && !all_targets {
            return None;
        }
        if integration_test
            && (workspace
                || packages.len() != 1
                || !heavy_package.is_some_and(|heavy| packages.contains(heavy)))
        {
            return None;
        }
    }
    if workspace {
        Some(Selection::Workspace)
    } else {
        (!packages.is_empty()).then_some(Selection::Packages(packages))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum SuiteLearning {
    #[default]
    Attributable,
    Representative,
    Ambiguous,
}

impl SuiteLearning {
    pub(crate) fn for_item(
        item: &ProcessBatchItem,
        class: CellCommandClass,
        closure: Option<&CompileClosure>,
    ) -> Self {
        if item
            .command_resource_identity
            .as_ref()
            .is_some_and(|identity| identity.suite.is_some())
            || !Self::is_cargo_class(class)
        {
            return Self::Attributable;
        }
        match item.execution {
            ProcessBatchExecution::Direct => {
                let args = std::iter::once(item.program.as_str())
                    .chain(item.args.iter().map(String::as_str))
                    .collect::<Vec<_>>();
                Self::for_argv(&args, class, closure, Self::preserves_compile(&item.env))
            }
            ProcessBatchExecution::NativeShell if item.args.len() == 1 => {
                Self::for_shell(&item_command(item), class, closure, &item.env)
            }
            ProcessBatchExecution::NativeShell => Self::Ambiguous,
        }
    }

    pub(crate) fn for_shell(
        command: &str,
        class: CellCommandClass,
        closure: Option<&CompileClosure>,
        env: &[(String, String)],
    ) -> Self {
        use cairn_common::shell_words::{
            command_line_without_redirects, is_assignment, Element, Operator, Piece,
        };
        if !Self::is_cargo_class(class) {
            return Self::Attributable;
        }
        let Some(elements) = command_line_without_redirects(command) else {
            return Self::Ambiguous;
        };
        let words = match elements.as_slice() {
            [Element::Piece(Piece::Command(words))] => words,
            [Element::Piece(Piece::Command(cd)), Element::Operator(Operator::And), Element::Piece(Piece::Command(words))]
                if matches!(cd.as_slice(), [program, path] if program.literal && path.literal && program.text == "cd" && path.text == "src-tauri") =>
            {
                words
            }
            _ => return Self::Ambiguous,
        };
        if words.iter().any(|word| !word.literal || word.substituted) {
            return Self::Ambiguous;
        }
        let assignments = words.iter().take_while(|word| is_assignment(word)).count();
        let args = words[assignments..]
            .iter()
            .map(|word| word.text.as_str())
            .collect::<Vec<_>>();
        Self::for_argv(
            &args,
            class,
            closure,
            Self::preserves_compile(env) && assignments == 0,
        )
    }

    fn preserves_compile(env: &[(String, String)]) -> bool {
        env.iter().all(|(name, _)| {
            matches!(
                name.as_str(),
                "CAIRN_RUN_ID"
                    | "CAIRN_HOME_URI"
                    | "CAIRN_WORKTREE_BRANCH"
                    | cairn_common::executor_protocol::BATCH_EXECUTOR_ENV
            )
        })
    }

    fn is_cargo_class(class: CellCommandClass) -> bool {
        matches!(
            class,
            CellCommandClass::CargoClippy | CellCommandClass::CargoTest
        )
    }

    fn for_argv(
        args: &[&str],
        class: CellCommandClass,
        closure: Option<&CompileClosure>,
        default_env: bool,
    ) -> Self {
        let verb = match class {
            CellCommandClass::CargoClippy => "clippy",
            CellCommandClass::CargoTest => "test",
            _ => return Self::Attributable,
        };
        if !matches!(args, ["cargo", subcommand, ..] if *subcommand == verb) {
            return Self::Ambiguous;
        }
        if !default_env || matches!(closure, Some(CompileClosure::Narrow)) {
            return Self::Attributable;
        }
        let heavy_package = match closure {
            Some(CompileClosure::Reaches(name)) => Some(name.as_str()),
            _ => None,
        };
        match parse_selection(args, SelectionPurpose::ClassReplacement { heavy_package }) {
            Some(Selection::Workspace) => Self::Representative,
            Some(Selection::Packages(_)) if heavy_package.is_some() => Self::Representative,
            _ => Self::Attributable,
        }
    }

    pub(crate) fn suite(self, suite: Option<&str>) -> Option<&str> {
        if self == Self::Ambiguous {
            None
        } else {
            suite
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
    CellRequest, ProcessBatch, ProcessBatchExecution, ProcessBatchFile, ProcessBatchItem,
    ProcessSandboxMode,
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

// WHY: a base-content bundle runs to megabytes and a queued check is cloned at
// every retry boundary, so clones share the payload rather than copy it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContentTransport(Vec<(String, std::sync::Arc<str>)>);

impl ContentTransport {
    pub fn get(&self, content_env: &str) -> Option<&std::sync::Arc<str>> {
        self.0
            .iter()
            .find(|(name, _)| name == content_env)
            .map(|(_, contents)| contents)
    }

    pub fn entries(&self) -> Vec<(&str, &str)> {
        self.0
            .iter()
            .map(|(name, contents)| (name.as_str(), contents.as_ref()))
            .collect()
    }

    pub fn to_env(&self) -> Vec<(String, String)> {
        self.0
            .iter()
            .map(|(name, contents)| (name.clone(), contents.to_string()))
            .collect()
    }

    pub fn only(&self, keep: impl Fn(&str) -> bool) -> Self {
        Self(
            self.0
                .iter()
                .filter(|(name, _)| keep(name))
                .cloned()
                .collect(),
        )
    }
}

impl Extend<(String, String)> for ContentTransport {
    fn extend<I: IntoIterator<Item = (String, String)>>(&mut self, entries: I) {
        self.0.extend(
            entries
                .into_iter()
                .map(|(name, contents)| (name, contents.into())),
        );
    }
}

impl From<Vec<(String, String)>> for ContentTransport {
    fn from(entries: Vec<(String, String)>) -> Self {
        let mut transport = Self::default();
        transport.extend(entries);
        transport
    }
}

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
    fn cargo_class_learning_tracks_single_invocations_and_heavy_targets() {
        use CellCommandClass::{CargoClippy, CargoTest};
        use SuiteLearning::{Ambiguous, Attributable, Representative};

        let heavy = CompileClosure::Reaches("cairn-core".into());
        for (command, class, closure, expected) in [
            (
                "cargo clippy -p cairn-core --all-targets",
                CargoClippy,
                Some(&heavy),
                Representative,
            ),
            (
                "cd src-tauri && cargo test -p cairn-core --test fleet -- one_test",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            ("cargo clippy --workspace", CargoClippy, None, Attributable),
            (
                "cargo clippy -p cairn-core",
                CargoClippy,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo clippy --workspace -- --all-targets",
                CargoClippy,
                None,
                Attributable,
            ),
            (
                "cargo test --workspace --all-targets",
                CargoTest,
                None,
                Representative,
            ),
            (
                "cargo test --workspace --exclude cairn-core",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test --workspace --doc",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test -p carrier --test smoke",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test -p leaf",
                CargoTest,
                Some(&CompileClosure::Narrow),
                Attributable,
            ),
            (
                "cargo clippy && cargo test",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo clippy; cargo build",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo clippy | tee output",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo clippy $(printf -- --workspace)",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo test -p cairn-core",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
        ] {
            assert_eq!(
                SuiteLearning::for_shell(command, class, closure, &[]),
                expected,
                "{command}"
            );
        }

        let items = ["clippy", "test"].map(|verb| ProcessBatchItem {
            args: vec![verb.into(), "--workspace".into(), "--all-targets".into()],
            ..env_only_check_item(Vec::new())
        });
        for (item, class) in items.iter().zip([CargoClippy, CargoTest]) {
            assert_eq!(item.command_class(), class);
            assert_eq!(SuiteLearning::for_item(item, class, None), Representative);
            let metadata = SuiteLearning::for_item(item, class, None);
            let key = crate::resource_profiles::suite_key("cairn", None, class).unwrap();
            assert_eq!(metadata.suite(Some(&key)), Some(key.as_str()));
        }
    }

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
