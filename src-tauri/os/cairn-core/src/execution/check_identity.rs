use sha2::{Digest, Sha256};

use crate::config::project_settings::{CheckCommand, RuntimeInstrument};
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
    pub runner_build_id: Option<String>,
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

/// The toolchains whose version is part of this check's verdict environment, by
/// the name the probe records them under, sorted.
///
/// Undeclared resolves to every probed toolchain. A check that says nothing
/// about its runtime may depend on any of it, and the two ways to be wrong are
/// not symmetric: keying on a toolchain the check never touches costs a re-run
/// when that toolchain changes version, while omitting one it does touch lets a
/// verdict from one version answer for another (a Bun 1.4.4 green standing in
/// for a Bun 1.3.14 run in which 101 tests fail).
pub fn verdict_runtime_instruments(check: &CheckCommand) -> Vec<&'static str> {
    let mut instruments = check
        .runtime
        .as_deref()
        .unwrap_or(RuntimeInstrument::ALL)
        .iter()
        .map(|instrument| instrument.as_str())
        .collect::<Vec<_>>();
    instruments.sort_unstable();
    instruments.dedup();
    instruments
}

/// The runtime a lookup expects `check`'s verdict to have been produced under:
/// each of its instruments at the version `expected_toolchain` (from
/// `cairn_checkenv::expected_toolchain_identity_in`) records.
///
/// Every reuse key is built from this function, whether the caller holds a
/// plan (which carries the result, computed when it was planned) or the
/// configured check, so the two entry points cannot disagree.
pub fn expected_verdict_runtime(
    check: &CheckCommand,
    expected_toolchain: &str,
) -> Vec<(String, String)> {
    cairn_checkenv::runtime_versions(verdict_runtime_instruments(check), Some(expected_toolchain))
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
    base_findings: Option<&str>,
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
    // A base-subtracting verdict is what the tree adds over the base finding
    // set it was shipped ([`base_findings_fingerprint`]), so that set is part
    // of what it attests to. Trailing and only when a set ships, so a run of
    // the base itself keeps the key its own row was recorded under.
    if let Some(base_findings) = base_findings {
        field(&mut hasher, "base-findings");
        field(&mut hasher, base_findings);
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

/// The fingerprint of the base finding set a base-subtracting check was
/// shipped: the recorded fingerprints as a multiset, or `None` for a base
/// whose set is not recorded, which the script answers with no verdict. An
/// empty set is a clean base, a different question from an unrecorded one.
///
/// The set alone decides the verdict; where it came from (the base's label,
/// commit and tree, the reason one is missing) only labels the report, so two
/// bases that recorded the same set share a verdict.
pub(crate) fn base_findings_fingerprint(fingerprints: Option<&[String]>) -> String {
    let mut hasher = Sha256::new();
    field(&mut hasher, "check-base-findings-v1");
    match fingerprints {
        Some(fingerprints) => {
            let mut sorted: Vec<&String> = fingerprints.iter().collect();
            sorted.sort();
            field(&mut hasher, "recorded");
            field(&mut hasher, &sorted.len().to_string());
            for fingerprint in sorted {
                field(&mut hasher, fingerprint);
            }
        }
        None => field(&mut hasher, "unrecorded"),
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
    pub runner_build_id: Option<String>,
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
        runner_build_id,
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
            runner_build_id.as_deref(),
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
        option(&mut hasher, runner_build_id.as_deref());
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
        runner_build_id,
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
            runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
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
            None,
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
        let original = content_identity(&check, &selector, None, "tree", None, None);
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
            content_identity(&check, &selector, None, "tree", None, None)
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
                None,
            )
            .fingerprint
        };
        let implicit = identity("command: bun run x\nimpact: [a/**]\n");
        let full = identity("command: bun run x\nimpact: [a/**]\ntree: full\n");
        let impact = identity("command: bun run x\nimpact: [a/**]\ntree: impact\n");
        assert_eq!(implicit, full);
        assert_ne!(implicit, impact);
    }

    /// Every instrument a check can declare is one the probe measures, so a
    /// declared instrument never reads as `unrecorded` on a run that was
    /// measured.
    #[test]
    fn every_declarable_instrument_is_probed() {
        for instrument in RuntimeInstrument::ALL {
            assert!(
                cairn_checkenv::RUNTIME_INSTRUMENTS.contains(&instrument.as_str()),
                "{instrument:?} is declarable but never probed"
            );
        }
        assert_eq!(
            verdict_runtime_instruments(&command("command: bun run lint\n")),
            ["bun", "rustc"],
            "an undeclared check depends on every declarable toolchain"
        );
        let mut declarable = RuntimeInstrument::ALL
            .iter()
            .map(|instrument| instrument.as_str())
            .collect::<Vec<_>>();
        let mut keyed = cairn_checkenv::KEYED_INSTRUMENTS.to_vec();
        declarable.sort_unstable();
        keyed.sort_unstable();
        assert_eq!(
            declarable, keyed,
            "keys and fingerprints carry exactly the declarable instruments"
        );
    }

    /// The runner expects the Node its own PATH resolves (Homebrew's 26 on a
    /// desktop), and an executor's lane records the pinned 24.22.2 in its bin.
    /// Node is recorded on both sides but keys neither, so the two still name
    /// one verdict environment; were Node in an undeclared check's key, no
    /// executor verdict would ever answer this runner's lookup or gate.
    #[test]
    fn a_runners_host_node_and_an_executors_pinned_node_key_one_verdict() {
        let rustc = "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: aarch64-apple-darwin";
        let expected = format!("{rustc};bun=1.4.4;node=26.12.1");
        let measured = format!("{rustc};bun=1.4.4;node=24.22.2");
        let check = command("command: bun run test:frontend:scoped\n");
        let key = |runtime: &[(String, String)]| {
            cairn_checkenv::verdict_environment_with_runtime("declared", runtime)
        };
        let lookup = key(&expected_verdict_runtime(&check, &expected));
        let row = key(&cairn_checkenv::runtime_versions(
            verdict_runtime_instruments(&check),
            Some(&measured),
        ));
        assert_eq!(lookup, row);
        assert_eq!(
            cairn_checkenv::instrument_version(&measured, "node"),
            Some("24.22.2"),
            "the row still records which Node ran"
        );
    }

    #[test]
    fn declared_instruments_are_the_whole_runtime_and_empty_means_none() {
        assert!(
            verdict_runtime_instruments(&command("command: node --test\nruntime: []\n")).is_empty()
        );
        let expected = expected_verdict_runtime(
            &command("command: bun run test:api\nruntime: [bun]\n"),
            "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x;bun=1.3.14",
        );
        assert_eq!(expected, vec![("bun".to_string(), "1.3.14".to_string())]);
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
                runner_build_id: Some("build-1".into()),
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
                    runner_build_id: None,
                    variable_names: vec!["FLAG".into()],
                },
                |_| value.map(str::to_string),
            )
        };
        assert_ne!(make(None).fingerprint, make(Some("")).fingerprint);
        assert_ne!(make(Some("a")).fingerprint, make(Some("b")).fingerprint);
    }
}
