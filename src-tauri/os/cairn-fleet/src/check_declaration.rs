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
        return matches!(purpose, SelectionPurpose::Placement).then_some(Selection::Workspace);
    }
    let runs_tests = SuiteLearning::invokes(words, CellCommandClass::CargoTest);
    let words_for_clippy = words.starts_with(&["cargo", "clippy"]);
    let build = words.starts_with(&["cargo", "build"]);
    let flags: &[&str] = match words {
        ["cargo", "build" | "test" | "check" | "clippy", rest @ ..] => rest,
        ["cargo", "nextest", "run", rest @ ..] => rest,
        ["bun", "run", "test:rust", "suite", rest @ ..] => rest,
        ["bun", "run", "test:rust" | "test:rust:full", rest @ ..] => rest,
        _ => return None,
    };
    let mut packages = std::collections::BTreeSet::new();
    let mut workspace = false;
    let mut integration_test = false;
    let mut library_only = false;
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
                "--test" if runs_tests => integration_test = true,
                "--lib" if runs_tests => library_only = true,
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
        // WHY: with several packages, Cargo builds only those that own a matching
        // target, so the package that reaches the heavy crate may not be built.
        let builds_the_heavy_crate = heavy_package.is_some_and(|heavy| {
            packages.len() == 1 || (!integration_test && packages.contains(heavy))
        });
        if (integration_test || library_only) && (workspace || !builds_the_heavy_crate) {
            return None;
        }
    }
    if workspace {
        Some(Selection::Workspace)
    } else {
        (!packages.is_empty()).then_some(Selection::Packages(packages))
    }
}

const HARMLESS_PROGRAMS: &[&str] = &[
    "cat", "cut", "echo", "exit", "grep", "head", "printf", "rg", "set", "sort", "tail", "tee",
    "tr", "uniq", "wc",
];

#[derive(Debug, Default)]
pub struct CommandScript {
    pub commands: Vec<ScriptCommand>,
    pub unknown: bool,
}

#[derive(Debug)]
pub struct ScriptCommand {
    pub argv: Option<Vec<String>>,
    pub assignments: Vec<Option<String>>,
    pub status_survives: bool,
}

impl CommandScript {
    pub fn read(command: &str) -> Self {
        use cairn_common::shell_words::{
            command_line_without_redirects, is_assignment, Element, Operator, Piece, Word,
        };

        let mut script = Self::default();
        let Some(elements) = command_line_without_redirects(command) else {
            script.unknown = true;
            return script;
        };
        let literal = |word: &Word| word.literal.then(|| word.text.clone());
        let mut in_workspace_dir = false;
        let mut pipefail = opens_with_pipefail(command);
        let mut options_set = false;
        for (index, element) in elements.iter().enumerate() {
            let words = match element {
                Element::Piece(Piece::Command(words)) => words,
                Element::Piece(_) | Element::Operator(Operator::Background) => {
                    script.unknown = true;
                    continue;
                }
                Element::Operator(_) => continue,
            };
            if words.iter().any(|word| word.substituted) {
                script.unknown = true;
                continue;
            }
            let split = words.iter().take_while(|word| is_assignment(word)).count();
            let (assignments, argv) = words.split_at(split);
            let Some(program) = argv.first() else {
                script.unknown |= !assignments.iter().all(|word| {
                    word.text.ends_with("=$?") || word.text.ends_with("=${PIPESTATUS[0]}")
                });
                continue;
            };
            if program.literal && HARMLESS_PROGRAMS.contains(&program.text.as_str()) {
                if program.text == "set" {
                    pipefail &= !options_set;
                    options_set = true;
                }
                continue;
            }
            if assignments.is_empty()
                && !in_workspace_dir
                && matches!(argv, [cd, path] if cd.literal && path.literal
                    && cd.text == "cd" && path.text == "src-tauri")
                && matches!(
                    elements.get(index + 1),
                    Some(Element::Operator(Operator::And))
                )
            {
                in_workspace_dir = true;
                continue;
            }
            script.unknown |= in_workspace_dir && program.text != "cargo";
            script.commands.push(ScriptCommand {
                argv: argv.iter().map(literal).collect(),
                assignments: assignments.iter().map(literal).collect(),
                status_survives: status_survives(&elements, index, pipefail),
            });
        }
        script
    }
}

// WHY: read from the raw text, because a redirect that fails to open, a subshell
// or an unusual argument leaves the option unset, and the parsed words hide some of those.
fn opens_with_pipefail(command: &str) -> bool {
    command
        .trim_start()
        .strip_prefix("set -")
        .and_then(|rest| rest.split_once("o pipefail"))
        .is_some_and(|(flags, rest)| {
            let rest = rest.trim_start_matches([' ', '\t']);
            flags.chars().all(|c| matches!(c, 'e' | 'u' | 'x'))
                && (rest.starts_with([';', '\n']) || rest.starts_with("&&"))
        })
}

fn status_survives(
    elements: &[cairn_common::shell_words::Element],
    index: usize,
    pipefail: bool,
) -> bool {
    use cairn_common::shell_words::{Element, Operator, Piece};

    let before = index.checked_sub(1).map(|before| &elements[before]);
    if matches!(before, Some(Element::Operator(Operator::Or))) {
        return false;
    }
    let heads_pipeline = !matches!(
        before,
        Some(Element::Operator(Operator::Pipe | Operator::PipeAll))
    );
    let mut rest = &elements[index + 1..];
    while let [others @ .., Element::Operator(Operator::Sequence)] = rest {
        rest = others;
    }
    let mut piped = false;
    while let [Element::Operator(Operator::Pipe | Operator::PipeAll), Element::Piece(Piece::Command(_)), others @ ..] =
        rest
    {
        piped = true;
        rest = others;
    }
    if piped && !pipefail {
        while let [Element::Operator(Operator::Sequence), others @ ..] = rest {
            rest = others;
        }
        return heads_pipeline
            && matches!(rest, [Element::Piece(Piece::Command(words))]
                if matches!(words.as_slice(), [exit, status]
                    if exit.text == "exit" && status.text == "${PIPESTATUS[0]}"));
    }
    while let [Element::Operator(Operator::And), Element::Piece(Piece::Command(_)), others @ ..] =
        rest
    {
        rest = others;
    }
    rest.is_empty()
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
        if !Self::is_cargo_class(class) {
            return Self::Attributable;
        }
        let script = CommandScript::read(command);
        let [ScriptCommand {
            argv: Some(argv),
            assignments,
            status_survives,
        }] = script.commands.as_slice()
        else {
            return Self::Ambiguous;
        };
        if script.unknown {
            return Self::Ambiguous;
        }
        let args = argv.iter().map(String::as_str).collect::<Vec<_>>();
        let learning = Self::for_argv(
            &args,
            class,
            closure,
            Self::preserves_compile(env) && assignments.is_empty(),
        );
        // WHY: `cargo test | tail` succeeds when the compile fails, and a compile
        // that stopped early would read as a genuinely smaller one.
        if learning == Self::Representative && !status_survives {
            return Self::Attributable;
        }
        learning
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

    fn invokes(args: &[&str], class: CellCommandClass) -> bool {
        match class {
            CellCommandClass::CargoClippy => matches!(
                args,
                ["cargo", "clippy", ..] | ["bun", "run", "check:rust", ..]
            ),
            CellCommandClass::CargoTest => matches!(
                args,
                ["cargo", "test", ..]
                    | ["cargo", "nextest", "run", ..]
                    | ["bun", "run", "test:rust" | "test:rust:full", ..]
            ),
            _ => false,
        }
    }

    fn for_argv(
        args: &[&str],
        class: CellCommandClass,
        closure: Option<&CompileClosure>,
        default_env: bool,
    ) -> Self {
        if !Self::is_cargo_class(class) {
            return Self::Attributable;
        }
        if !Self::invokes(args, class) {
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

pub struct PureVerdictBatchItem {
    pub manual_request_id: Option<String>,
    pub result_identity: cairn_domain::CheckResultIdentity,
    pub process: cairn_common::executor_protocol::ProcessBatchItem,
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

#[cfg(test)]
#[path = "check_declaration_tests.rs"]
mod batch_contract_tests;
