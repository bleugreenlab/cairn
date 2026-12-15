use sha2::{Digest, Sha256};

use crate::config::project_settings::CheckCommand;
use crate::execution::inputs::InputSelector;

pub const CHECK_RESULT_SCHEMA_VERSION: u32 = 1;
pub const CHECK_PARSER_VERSION: u32 = 2;
const CONTENT_IDENTITY_VERSION: &str = "check-content-v1";

/// Runtime declarations used by the Rust self-skip ledger. Their values change
/// whether a self-skip is authorized, so Rust checks include them even when the
/// project does not repeat them in configuration.
pub const RUST_SKIP_LEDGER_ENVIRONMENT: &[&str] = &[
    "CAIRN_JJ_TESTS_OPTIONAL",
    "CAIRN_SYNC_TESTS_OPTIONAL",
    "CAIRN_TEST_SYNC_URL",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckContentIdentity {
    pub fingerprint: String,
    pub filtered_tree_hash: String,
    pub selector_definition: Vec<String>,
    pub result_schema_version: u32,
    pub parser_version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashedEnvironmentVariable {
    pub name: String,
    pub value_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckEnvironmentIdentity {
    pub fingerprint: String,
    pub os: String,
    pub arch: String,
    pub executor_id: Option<String>,
    pub device_id: Option<String>,
    pub capabilities: Vec<String>,
    /// The check-semantics identity the key is made under
    /// (`cairn_checkenv::check_semantics_identity`), never the whole-build
    /// implementation identity: builds whose check semantics agree share keys.
    pub check_semantics_id: Option<String>,
    pub variables: Vec<HashedEnvironmentVariable>,
}

fn field(hasher: &mut Sha256, value: &str) {
    hasher.update(value.len().to_be_bytes());
    hasher.update(value.as_bytes());
}

fn option(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        Some(value) => {
            field(hasher, "some");
            field(hasher, value);
        }
        None => field(hasher, "none"),
    }
}

fn strings(hasher: &mut Sha256, values: &[String]) {
    field(hasher, &values.len().to_string());
    for value in values {
        field(hasher, value);
    }
}

fn digest(hasher: Sha256) -> String {
    format!("{:x}", hasher.finalize())
}

pub fn verdict_environment_names(check: &CheckCommand) -> Vec<String> {
    let mut names = check.verdict_environment.clone();
    if is_rust_check(&check.command) {
        names.extend(
            RUST_SKIP_LEDGER_ENVIRONMENT
                .iter()
                .map(|name| (*name).to_string()),
        );
    }
    names.sort();
    names.dedup();
    names
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum VerdictRuntime {
    Keyed(Vec<&'static str>),
    NotReusable(String),
}

// Placement names mapped to the names recorded by cairn-checkenv.
const KEYED_TOOLCHAINS: &[(&str, &str)] = &[("bun", "bun"), ("rust", "rustc")];

pub(crate) fn verdict_runtime(check: &CheckCommand) -> VerdictRuntime {
    let toolchains = check
        .executor
        .as_ref()
        .map_or(&[][..], |executor| executor.required_toolchains.as_slice());
    if toolchains.is_empty() {
        return VerdictRuntime::NotReusable(
            "declares no toolchains in executor.requiredToolchains, so no runtime can key its verdict".into(),
        );
    }
    let mut instruments = Vec::new();
    for toolchain in toolchains {
        let Some((_, instrument)) = KEYED_TOOLCHAINS
            .iter()
            .find(|(name, _)| *name == toolchain.as_str())
        else {
            return VerdictRuntime::NotReusable(format!(
                "declares {toolchain}, a host toolchain no verdict key can carry yet"
            ));
        };
        instruments.push(*instrument);
    }
    instruments.sort_unstable();
    instruments.dedup();
    VerdictRuntime::Keyed(instruments)
}

impl VerdictRuntime {
    pub(crate) fn instruments(&self) -> &[&'static str] {
        match self {
            Self::Keyed(instruments) => instruments,
            Self::NotReusable(_) => &[],
        }
    }

    pub(crate) fn reuse_refusal(&self) -> Option<&str> {
        match self {
            Self::Keyed(_) => None,
            Self::NotReusable(reason) => Some(reason),
        }
    }
}

/// The lane's keyed instruments at the versions expected in the checkout.
pub(crate) fn expected_verdict_runtime(
    runtime: &VerdictRuntime,
    expected_toolchain: &str,
) -> Vec<(String, String)> {
    cairn_checkenv::runtime_versions(
        runtime.instruments().iter().copied(),
        Some(expected_toolchain),
    )
}

/// The toolchain identity a plan set run in `checkout` expects, for
/// `selection::plan_checks`. Probed here, by the caller, so the planner
/// itself stays a pure function; the probe is held per rust-toolchain pin, and
/// an empty check set probes nothing.
pub(crate) fn expected_planning_toolchain(
    checks: &std::collections::HashMap<String, CheckCommand>,
    checkout: &std::path::Path,
) -> String {
    if checks.is_empty() {
        String::new()
    } else {
        cairn_checkenv::expected_toolchain_identity_in(checkout)
    }
}

/// A runtime as a reader sees it beside a platform: `rustc 1.97.1 (8bab26f4f
/// 2026-07-14), bun 1.4.4`. One label wherever a verdict names where it came
/// from, so a red and the green it is compared with can be read side by side.
pub fn runtime_label(runtime: &[(String, String)]) -> String {
    runtime
        .iter()
        .map(|(instrument, version)| {
            // rustc's version line already opens with its own name.
            match version.strip_prefix(instrument.as_str()) {
                Some(rest) if rest.starts_with(' ') => format!("{instrument}{rest}"),
                _ => format!("{instrument} {version}"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The platform families whose result for this check the project counts as its
/// verdict.
///
/// Empty means "any platform's answer counts", which a check states only by
/// declaring an empty `verdictPlatforms` list. Executor selectors are an
/// independent capability constraint and never broaden this trust set.
///
/// Undeclared resolves to the runner's own platform. A lane that cannot leave
/// the runner's machine is therefore always on a trusted platform, and a lane
/// free to move goes only to machines on that platform. Reading the silence as
/// "anywhere" is what let one idle Windows box publish `#[cfg(windows)]`
/// dead-code findings as a PR's lane verdict.
pub fn verdict_platforms(check: &CheckCommand) -> Vec<String> {
    check
        .verdict_platforms
        .clone()
        .unwrap_or_else(|| vec![gating_platform().to_string()])
}

/// The platform a project gates on when it has not said otherwise: the one the
/// runner itself is on, which is also the colocated executor's platform. An
/// undeclared check counts verdicts only from machines on it.
pub fn gating_platform() -> &'static str {
    std::env::consts::OS
}

fn is_rust_check(command: &str) -> bool {
    command.contains("test:rust") || command.contains("cargo test") || command.contains("nextest")
}

pub(crate) fn content_identity(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    change: Option<&str>,
    against_a_base: bool,
) -> CheckContentIdentity {
    let filtered_tree_hash = if selector.keys_on_whole_tree() {
        tree_hash.to_string()
    } else {
        entries
            .map(|entries| crate::execution::selection::check_input_hash(entries, selector))
            .unwrap_or_else(|| tree_hash.to_string())
    };
    let mut selector_definition = selector.definition().to_vec();
    selector_definition.sort();

    let mut hasher = Sha256::new();
    field(&mut hasher, CONTENT_IDENTITY_VERSION);
    field(&mut hasher, &filtered_tree_hash);
    field(&mut hasher, &check.command);
    strings(&mut hasher, &selector_definition);
    field(&mut hasher, check.policy.as_str());
    field(&mut hasher, check.when.as_str());
    field(&mut hasher, check.resource_class.as_str());
    option(
        &mut hasher,
        check.timeout.map(|value| value.to_string()).as_deref(),
    );
    if let Some(executor) = check.executor.as_ref() {
        field(&mut hasher, "executor");
        option(&mut hasher, executor.name.as_deref());
        option(&mut hasher, executor.os.as_deref());
        let mut required = executor.required_toolchains.clone();
        required.sort();
        strings(&mut hasher, &required);
    } else {
        field(&mut hasher, "no-executor");
    }
    field(&mut hasher, &CHECK_RESULT_SCHEMA_VERSION.to_string());
    field(&mut hasher, &CHECK_PARSER_VERSION.to_string());
    // A selector check whose selection cannot narrow runs its `fullCommand`, so
    // that command is part of what the verdict attests to. Trailing and only
    // when declared, so every check without one keeps its key byte for byte.
    if let Some(full_command) = check.full_command.as_deref() {
        field(&mut hasher, "full-command");
        field(&mut hasher, full_command);
    }
    // An impact-slice verdict was produced from the slice, not a checkout, so
    // it may not answer for the same check run in a cell (or the reverse).
    // Trailing and only for `impact`, so every `tree: full` key is unchanged.
    if !check.tree.is_full() {
        field(&mut hasher, "tree");
        field(&mut hasher, check.tree.as_str());
    }
    // A base-relative verdict answers for its tree measured against one change
    // ([`change_fingerprint`]), so that change is part of what it attests to.
    // Trailing and only for such a check, so every other key is unchanged.
    if let Some(change) = change {
        field(&mut hasher, "change");
        field(&mut hasher, change);
    }
    // A base-subtracting check measured against a distinct base runs a
    // different measurement from a run of its own base (rust-lint's whole-tree
    // verdict includes rustfmt; its branch verdict does not), so the mode is
    // part of what its row attests to. The base's finding set is not: the row
    // records the tree's set, and the verdict is that set judged against the
    // base's as the store records it at read time
    // (`lint_baseline::judge_recorded_row_conn`). Trailing and only for that
    // mode, so a run of the base itself keeps the key its own row was
    // recorded under.
    if against_a_base {
        field(&mut hasher, "judged-against-a-base");
    }

    CheckContentIdentity {
        fingerprint: digest(hasher),
        filtered_tree_hash,
        selector_definition,
        result_schema_version: CHECK_RESULT_SCHEMA_VERSION,
        parser_version: CHECK_PARSER_VERSION,
    }
}

/// Workspace-only projection of the policy actually handed to execution.
/// Population copies mutable files from the primary code checkout, not from
/// the immutable configuration store. Until those bytes are sealed, no verdict
/// using population may be reused (including patterns that currently match nothing).
pub(crate) fn workspace_inputs_reusable(
    policy: &crate::config::project_settings::ExecutionProjectPolicy,
) -> bool {
    policy.populate.is_empty()
}

/// `check` is the selected configured entry, not its expanded command: the
/// existing key already captures execution, and every planning route must apply
/// the same projection to that key.
pub(crate) fn workspace_input_hash(
    existing: &str,
    check: &CheckCommand,
    policy: &crate::config::project_settings::ExecutionProjectPolicy,
    extra_inputs: &std::collections::HashMap<String, Vec<String>>,
) -> String {
    let mut hasher = Sha256::new();
    field(&mut hasher, "workspace-check-effective-inputs-v1");
    field(&mut hasher, existing);
    field(
        &mut hasher,
        &serde_json::to_string(check).expect("check is serializable"),
    );
    strings(&mut hasher, &policy.setup_commands);
    let mut requires = policy
        .requires
        .iter()
        .map(|value| serde_json::to_string(value).expect("capability is serializable"))
        .collect::<Vec<_>>();
    requires.sort();
    requires.dedup();
    strings(&mut hasher, &requires);
    field(&mut hasher, "populate-root:primary-code-checkout");
    field(
        &mut hasher,
        &serde_json::to_string(&policy.populate).expect("populate is serializable"),
    );
    // All domains matter to narrow-memory placement, even declarations whose
    // globs match no current input. The runner receives this exact declaration set.
    field(&mut hasher, &runner_inputs_json(extra_inputs));
    digest(hasher)
}

/// Inline transport avoids leaking an orchestrator-local asset path to remote cells.
pub(crate) const CHECK_RUNNER_INPUTS_ENV: &str = "CAIRN_CHECK_RUNNER_INPUTS";

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct CheckRunnerInputs<'a> {
    version: u32,
    extra_inputs: std::collections::BTreeMap<&'a String, &'a Vec<String>>,
}

pub(crate) fn runner_inputs_json(
    extra_inputs: &std::collections::HashMap<String, Vec<String>>,
) -> String {
    serde_json::to_string(&CheckRunnerInputs {
        version: 1,
        extra_inputs: extra_inputs.iter().collect(),
    })
    .expect("runner input declarations are serializable")
}

/// The fingerprint of the change a base-relative check was measured against:
/// the changed paths its inputs select, and, for a check shipped base content,
/// each bundled path with the base blob it came from (`None` where the base has
/// no such file). Two evaluations that fingerprint alike handed their command
/// the same change, so one's verdict answers for the other's.
pub(crate) fn change_fingerprint(
    paths: &[&str],
    base_content: Option<&[(String, Option<String>)]>,
) -> String {
    let mut hasher = Sha256::new();
    field(&mut hasher, "check-change-v1");
    field(&mut hasher, &paths.len().to_string());
    for path in paths {
        field(&mut hasher, path);
    }
    match base_content {
        Some(bundle) => {
            field(&mut hasher, "base-content");
            field(&mut hasher, &bundle.len().to_string());
            for (path, blob) in bundle {
                field(&mut hasher, path);
                option(&mut hasher, blob.as_deref());
            }
        }
        None => field(&mut hasher, "no-base-content"),
    }
    digest(hasher)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckEnvironmentInput {
    pub os: String,
    pub arch: String,
    pub executor_id: Option<String>,
    pub device_id: Option<String>,
    pub capabilities: Vec<String>,
    pub check_semantics_id: Option<String>,
    pub variable_names: Vec<String>,
}

pub fn environment_identity(
    input: CheckEnvironmentInput,
    read_variable: impl Fn(&str) -> Option<String>,
) -> CheckEnvironmentIdentity {
    let CheckEnvironmentInput {
        os,
        arch,
        executor_id,
        device_id,
        mut capabilities,
        check_semantics_id,
        variable_names,
    } = input;

    capabilities.sort();
    capabilities.dedup();
    let mut names = variable_names;
    names.sort();
    names.dedup();
    let variables = names
        .iter()
        .cloned()
        .map(|name| {
            let mut value = Sha256::new();
            match read_variable(&name) {
                Some(secret) => {
                    field(&mut value, "present");
                    field(&mut value, &secret);
                }
                None => field(&mut value, "missing"),
            }
            HashedEnvironmentVariable {
                name,
                value_hash: digest(value),
            }
        })
        .collect::<Vec<_>>();

    let fingerprint = if executor_id.is_none() && device_id.is_none() {
        cairn_checkenv::fingerprint(
            &os,
            &arch,
            capabilities.clone(),
            check_semantics_id.as_deref(),
            names,
            &read_variable,
        )
    } else {
        // Reserved for identities that intentionally bind a verdict to one device.
        let mut hasher = Sha256::new();
        field(&mut hasher, "check-environment-v1");
        field(&mut hasher, &os);
        field(&mut hasher, &arch);
        option(&mut hasher, executor_id.as_deref());
        option(&mut hasher, device_id.as_deref());
        strings(&mut hasher, &capabilities);
        option(&mut hasher, check_semantics_id.as_deref());
        for variable in &variables {
            field(&mut hasher, &variable.name);
            field(&mut hasher, &variable.value_hash);
        }
        digest(hasher)
    };
    CheckEnvironmentIdentity {
        fingerprint,
        os,
        arch,
        executor_id,
        device_id,
        capabilities,
        check_semantics_id,
        variables,
    }
}

pub fn local_environment_identity(
    capabilities: impl IntoIterator<Item = String>,
    variable_names: impl IntoIterator<Item = String>,
) -> CheckEnvironmentIdentity {
    environment_identity(
        CheckEnvironmentInput {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            executor_id: None,
            device_id: None,
            capabilities: capabilities.into_iter().collect(),
            check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
            variable_names: variable_names.into_iter().collect(),
        },
        |name| std::env::var(name).ok(),
    )
}

pub fn combined_result_key(
    content: &CheckContentIdentity,
    environment: &CheckEnvironmentIdentity,
) -> String {
    let mut hasher = Sha256::new();
    field(&mut hasher, "check-result-v6");
    field(&mut hasher, &content.fingerprint);
    field(&mut hasher, &environment.fingerprint);
    digest(hasher)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn command(yaml: &str) -> CheckCommand {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn intree_content_identity_golden() {
        let identity = content_identity(
            &command("command: bun run x\n"),
            &InputSelector::everything(),
            None,
            "tree",
            None,
            false,
        );
        assert_eq!(
            identity.fingerprint,
            "3061d72d00219ae69e6b3d6af405f20712c5515e195267b32aaf12cf8a870c65"
        );
    }

    #[test]
    fn workspace_projection_tracks_effective_policy_without_changing_tree_identity() {
        let check = command("command: bun run x\nimpact: [a/**]\n");
        let selector = InputSelector::from_globs(&["a/**".into()]);
        let original = content_identity(&check, &selector, None, "tree", None, false);
        let policy = crate::config::project_settings::ExecutionProjectPolicy::default();
        let extras = HashMap::new();
        let make = |check: &CheckCommand,
                    policy: &crate::config::project_settings::ExecutionProjectPolicy,
                    extras: &HashMap<String, Vec<String>>| {
            workspace_input_hash(&original.fingerprint, check, policy, extras)
        };
        let baseline = make(&check, &policy, &extras);
        assert_ne!(baseline, original.fingerprint);
        let mut setup = policy.clone();
        setup.setup_commands = vec!["first".into(), "second".into()];
        assert_ne!(baseline, make(&check, &setup, &extras));
        let ordered = make(&check, &setup, &extras);
        setup.setup_commands.reverse();
        assert_ne!(ordered, make(&check, &setup, &extras));
        let mut requires = policy.clone();
        requires
            .requires
            .push(cairn_common::executor_protocol::ProjectCapability::GithubCredential);
        assert_ne!(baseline, make(&check, &requires, &extras));
        let no_match = HashMap::from([("rust:elsewhere".into(), vec!["missing/**".into()])]);
        assert_ne!(baseline, make(&check, &policy, &no_match));
        let empty = HashMap::from([("rust:elsewhere".into(), Vec::new())]);
        assert_ne!(baseline, make(&check, &policy, &empty));
        let mut narrow = check.clone();
        narrow.narrow_memory_class = Some(crate::config::project_settings::NarrowMemoryClass {
            excludes_crates: vec!["heavy".into()],
            excludes_selected: Vec::new(),
        });
        assert_ne!(baseline, make(&narrow, &policy, &extras));
        let changed = command("command: bun run different\n");
        assert_ne!(baseline, make(&changed, &policy, &extras));
        let mut populate = policy.clone();
        populate.populate.copy.push("missing/**".into());
        assert_ne!(baseline, make(&check, &populate, &extras));
        assert!(!workspace_inputs_reusable(&populate));
        assert!(workspace_inputs_reusable(&policy));
        assert_eq!(
            original,
            content_identity(&check, &selector, None, "tree", None, false)
        );
    }

    #[test]
    fn runner_payload_is_order_independent_and_retains_empty_declarations() {
        let a = HashMap::from([
            ("ts:b".into(), vec!["missing/**".into()]),
            ("rust:a".into(), vec![]),
        ]);
        let b = HashMap::from([
            ("rust:a".into(), vec![]),
            ("ts:b".into(), vec!["missing/**".into()]),
        ]);
        assert_eq!(runner_inputs_json(&a), runner_inputs_json(&b));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&runner_inputs_json(&a)).unwrap(),
            serde_json::json!({"version":1,"extraInputs":{"rust:a":[],"ts:b":["missing/**"]}})
        );
    }

    #[test]
    fn rust_checks_inherit_skip_ledger_environment_and_deduplicate_config() {
        let check = command(
            "command: bun run test:rust {changedFiles}\nverdictEnvironment:\n  - CUSTOM_FLAG\n  - CAIRN_TEST_SYNC_URL\n",
        );
        assert_eq!(
            verdict_environment_names(&check),
            vec![
                "CAIRN_JJ_TESTS_OPTIONAL",
                "CAIRN_SYNC_TESTS_OPTIONAL",
                "CAIRN_TEST_SYNC_URL",
                "CUSTOM_FLAG"
            ]
        );
        let non_rust = command("command: bunx tsc --noEmit\n");
        assert!(verdict_environment_names(&non_rust).is_empty());
    }

    /// `tree:` enters the key only when it says `impact`: a `tree: full` key is
    /// the key every existing check already has, and a slice verdict cannot
    /// answer for the same check run in a cell.
    #[test]
    fn tree_impact_changes_the_key_and_tree_full_does_not() {
        let selector = crate::execution::inputs::InputSelector::from_globs(&["a/**".to_string()]);
        let entries = vec![("a/x".to_string(), "1".repeat(40))];
        let identity = |yaml: &str| {
            content_identity(
                &command(yaml),
                &selector,
                Some(&entries),
                "tree",
                None,
                false,
            )
            .fingerprint
        };
        let implicit = identity("command: bun run x\nimpact: [a/**]\n");
        let full = identity("command: bun run x\nimpact: [a/**]\ntree: full\n");
        let impact = identity("command: bun run x\nimpact: [a/**]\ntree: impact\n");
        assert_eq!(implicit, full);
        assert_ne!(implicit, impact);
    }

    #[test]
    fn every_keyable_toolchain_is_probed() {
        let mut instruments = KEYED_TOOLCHAINS
            .iter()
            .map(|&(_, instrument)| instrument)
            .collect::<Vec<_>>();
        let mut keyed = cairn_checkenv::KEYED_INSTRUMENTS.to_vec();
        instruments.sort_unstable();
        keyed.sort_unstable();
        assert_eq!(instruments, keyed);
        assert!(keyed
            .iter()
            .all(|name| cairn_checkenv::RUNTIME_INSTRUMENTS.contains(name)));
    }

    #[test]
    fn only_declared_toolchain_versions_move_the_lookup_environment_and_input_key() {
        use crate::execution::checks::{check_command_identity, CheckChange};

        let base = "rustc=rustc 1.97.1;bun=1.3.14;node=24.22.2";
        let other_rust = base.replace("1.97.1", "1.99.1");
        let other_bun = base.replace("1.3.14", "1.4.4");
        let selector = InputSelector::from_globs(&["**".into()]);
        for (names, rust_matters) in [("bun", false), ("rust, bun", true)] {
            let check = command(&format!(
                "command: bun run check\nexecutor: {{requiredToolchains: [{names}]}}"
            ));
            let runtime = verdict_runtime(&check);
            let expected = |tools| {
                cairn_checkenv::verdict_environment_with_runtime(
                    "declared",
                    &expected_verdict_runtime(&runtime, tools),
                )
            };
            let key = |tools| {
                check_command_identity(
                    &check,
                    &selector,
                    None,
                    "tree",
                    "linux-x86_64",
                    tools,
                    CheckChange::unknown("test"),
                    "build",
                )
            };
            assert_eq!(expected(base) != expected(&other_rust), rust_matters);
            assert_eq!(key(base) != key(&other_rust), rust_matters);
            assert_ne!(expected(base), expected(&other_bun));
            assert_ne!(key(base), key(&other_bun));
            if rust_matters {
                let content = content_identity(&check, &selector, None, "tree", None, false);
                let former_environment = environment_identity(
                    CheckEnvironmentInput {
                        os: "linux".into(),
                        arch: "x86_64".into(),
                        executor_id: None,
                        device_id: None,
                        capabilities: vec![cairn_checkenv::keyed_identity(base)],
                        check_semantics_id: Some("build".into()),
                        variable_names: vec![],
                    },
                    |_| None,
                );
                assert_eq!(
                    key(base),
                    combined_result_key(&content, &former_environment)
                );
            }
        }
    }

    #[test]
    fn undeclared_verdict_platforms_resolve_to_the_runner_s_own_platform() {
        let check = command("command: bunx tsc --noEmit\n");
        assert_eq!(verdict_platforms(&check), vec![gating_platform()]);
    }

    #[test]
    fn a_declared_platform_set_is_lowercased_sorted_and_deduplicated() {
        let check = command(
            "command: bun run check:rust\nverdictPlatforms:\n  - macOS\n  - linux\n  - MACOS\n",
        );
        assert_eq!(verdict_platforms(&check), vec!["linux", "macos"]);
    }

    /// The opt-out is a declaration like any other: a lane that genuinely does
    /// not care which platform answers says so, rather than being guessed at.
    #[test]
    fn an_empty_declared_list_counts_every_platform() {
        let check = command("command: bun run lint\nverdictPlatforms: []\n");
        assert!(verdict_platforms(&check).is_empty());
    }

    #[test]
    fn executor_selectors_do_not_broaden_platform_trust() {
        let named = command(
            "command: bun run check:rust\nexecutor:\n  name: bglab-win\nverdictPlatforms: [macos]\n",
        );
        assert_eq!(verdict_platforms(&named), vec!["macos"]);
        let platform = command(
            "command: bun run check:rust\nexecutor:\n  os: windows\nverdictPlatforms: [macos]\n",
        );
        assert_eq!(verdict_platforms(&platform), vec!["macos"]);
        // A toolchain requirement narrows the fleet without settling a
        // platform, so trust still applies.
        let toolchain =
            command("command: bun run check:rust\nexecutor:\n  requiredToolchains:\n    - rust\n");
        assert_eq!(verdict_platforms(&toolchain), vec![gating_platform()]);
    }

    #[test]
    fn malformed_platform_declarations_are_rejected_instead_of_broadening_trust() {
        assert!(serde_yaml::from_str::<CheckCommand>(
            "command: bun run lint\nverdictPlatforms: [' ']\n"
        )
        .is_err());
        assert!(serde_yaml::from_str::<CheckCommand>(
            "command: bun run lint\nverdictPlatforms: [plan9]\n"
        )
        .is_err());
    }

    #[test]
    fn environment_identity_sorts_capabilities_and_hashes_values() {
        let secrets = HashMap::from([("TOKEN", "secret"), ("MODE", "strict")]);
        let identity = environment_identity(
            CheckEnvironmentInput {
                os: "linux".into(),
                arch: "x86_64".into(),
                executor_id: Some("executor".into()),
                device_id: Some("device".into()),
                capabilities: vec!["rust=1.80".into(), "bun=1.2".into(), "rust=1.80".into()],
                check_semantics_id: Some("build-1".into()),
                variable_names: vec!["TOKEN".into(), "MODE".into()],
            },
            |name| secrets.get(name).map(|value| (*value).to_string()),
        );
        assert_eq!(identity.capabilities, vec!["bun=1.2", "rust=1.80"]);
        assert_eq!(
            identity
                .variables
                .iter()
                .map(|v| v.name.as_str())
                .collect::<Vec<_>>(),
            vec!["MODE", "TOKEN"]
        );
        assert!(!format!("{identity:?}").contains("secret"));
    }

    #[test]
    fn environment_identity_changes_for_missing_and_changed_values() {
        let make = |value: Option<&str>| {
            environment_identity(
                CheckEnvironmentInput {
                    os: "macos".into(),
                    arch: "aarch64".into(),
                    executor_id: None,
                    device_id: None,
                    capabilities: Vec::new(),
                    check_semantics_id: None,
                    variable_names: vec!["FLAG".into()],
                },
                |_| value.map(str::to_string),
            )
        };
        assert_ne!(make(None).fingerprint, make(Some("")).fingerprint);
        assert_ne!(make(Some("a")).fingerprint, make(Some("b")).fingerprint);
    }
}
