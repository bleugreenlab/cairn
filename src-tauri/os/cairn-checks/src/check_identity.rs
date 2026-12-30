use sha2::{Digest, Sha256};
use std::collections::HashMap;

use crate::inputs::InputSelector;
use cairn_config::project_settings::CheckCommand;
use cairn_fleet::check_declaration::{
    ContentTransport, BASE_CONTENT_CONTENT_ENV, LINT_BASELINE_CONTENT_ENV,
};

pub const CHECK_RESULT_SCHEMA_VERSION: u32 = 1;
pub const CHECK_PARSER_VERSION: u32 = 2;
const CONTENT_IDENTITY_VERSION: &str = "check-content-v1";

pub const RUST_SKIP_LEDGER_ENVIRONMENT: &[&str] = &[
    "CAIRN_BUN_TESTS_OPTIONAL",
    "CAIRN_JJ_TESTS_OPTIONAL",
    "CAIRN_PYTHON_TESTS_OPTIONAL",
    "CAIRN_SYNC_TESTS_OPTIONAL",
    "CAIRN_TEST_SYNC_URL",
    "CAIRN_WRITE_PERMISSION_TESTS_OPTIONAL",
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
pub enum VerdictRuntime {
    Keyed(Vec<&'static str>),
    NotReusable(String),
}

const KEYED_TOOLCHAINS: &[(&str, &str)] = &[("bun", "bun"), ("rust", "rustc")];

pub fn verdict_runtime(check: &CheckCommand) -> VerdictRuntime {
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
    pub fn instruments(&self) -> &[&'static str] {
        match self {
            Self::Keyed(instruments) => instruments,
            Self::NotReusable(_) => &[],
        }
    }

    pub fn reuse_refusal(&self) -> Option<&str> {
        match self {
            Self::Keyed(_) => None,
            Self::NotReusable(reason) => Some(reason),
        }
    }
}

pub fn expected_verdict_runtime(
    runtime: &VerdictRuntime,
    expected_toolchain: &str,
) -> Vec<(String, String)> {
    cairn_checkenv::runtime_versions(
        runtime.instruments().iter().copied(),
        Some(expected_toolchain),
    )
}

pub fn expected_planning_toolchain(
    checks: &std::collections::HashMap<String, CheckCommand>,
    checkout: &std::path::Path,
) -> String {
    if checks.is_empty() {
        String::new()
    } else {
        cairn_checkenv::expected_toolchain_identity_in(checkout)
    }
}

pub fn runtime_label(runtime: &[(String, String)]) -> String {
    runtime
        .iter()
        .map(
            |(instrument, version)| match version.strip_prefix(instrument.as_str()) {
                Some(rest) if rest.starts_with(' ') => format!("{instrument}{rest}"),
                _ => format!("{instrument} {version}"),
            },
        )
        .collect::<Vec<_>>()
        .join(", ")
}

pub fn verdict_platforms(check: &CheckCommand) -> Vec<String> {
    check
        .verdict_platforms
        .clone()
        .unwrap_or_else(|| vec![gating_platform().to_string()])
}

pub fn gating_platform() -> &'static str {
    std::env::consts::OS
}

pub fn this_platform() -> String {
    format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH)
}

fn is_rust_check(command: &str) -> bool {
    command.contains("test:rust") || command.contains("cargo test") || command.contains("nextest")
}

pub fn content_identity(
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
            .map(|entries| crate::selection::check_input_hash(entries, selector))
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
    // WHY: each optional field below is appended only when present, so every key stored before the
    // field existed keeps its bytes.
    if let Some(arch) = check
        .executor
        .as_ref()
        .and_then(|selector| selector.arch.as_deref())
    {
        field(&mut hasher, "executor-arch");
        field(&mut hasher, arch);
    }
    if let Some(full_command) = check.full_command.as_deref() {
        field(&mut hasher, "full-command");
        field(&mut hasher, full_command);
    }
    let tree = crate::inputs::tree_in_force(check);
    if !tree.is_full() {
        field(&mut hasher, "tree");
        field(&mut hasher, tree.as_str());
    }
    if check.fixes {
        field(&mut hasher, "fixes");
    }
    if let Some(change) = change {
        field(&mut hasher, "change");
        field(&mut hasher, change);
    }
    if against_a_base {
        field(&mut hasher, "judged-against-a-base");
    }
    if !check.cross_targets.is_empty() {
        field(&mut hasher, "cross-targets");
        let mut declared: Vec<String> = check
            .cross_targets
            .iter()
            .map(|target| {
                format!(
                    "{}:{}:{}",
                    target.host_os, target.triple, target.sysroot_digest
                )
            })
            .collect();
        declared.sort();
        strings(&mut hasher, &declared);
    }

    CheckContentIdentity {
        fingerprint: digest(hasher),
        filtered_tree_hash,
        selector_definition,
        result_schema_version: CHECK_RESULT_SCHEMA_VERSION,
        parser_version: CHECK_PARSER_VERSION,
    }
}

pub fn workspace_inputs_reusable(
    policy: &cairn_config::project_settings::ExecutionProjectPolicy,
) -> bool {
    policy.populate.is_empty()
}

pub fn contribution_input_hash(
    head: &str,
    suite: &str,
    command: &str,
    revision: &cairn_config::project_source::ConfigRevision,
) -> String {
    use cairn_config::project_source::ConfigRevision;
    let source = match revision {
        ConfigRevision::WorkspaceCommit { .. } => "workspace",
        ConfigRevision::InTreeCommit(_) | ConfigRevision::InTreeCheckout => "in_tree",
    };
    format!(
        "{:x}",
        Sha256::digest(serde_json::to_string(&(head, suite, command, source)).unwrap_or_default())
    )
}

pub fn workspace_input_hash(
    existing: &str,
    check: &CheckCommand,
    policy: &cairn_config::project_settings::ExecutionProjectPolicy,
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
    field(&mut hasher, &runner_inputs_json(extra_inputs));
    digest(hasher)
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct CheckRunnerInputs<'a> {
    version: u32,
    extra_inputs: std::collections::BTreeMap<&'a String, &'a Vec<String>>,
}

pub fn runner_inputs_json(extra_inputs: &std::collections::HashMap<String, Vec<String>>) -> String {
    serde_json::to_string(&CheckRunnerInputs {
        version: 1,
        extra_inputs: extra_inputs.iter().collect(),
    })
    .expect("runner input declarations are serializable")
}

pub fn change_fingerprint(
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

#[allow(clippy::too_many_arguments)]
pub fn command_result_identity(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    platform: &str,
    toolchain: &str,
    change: Option<&str>,
    against_a_base: bool,
    check_semantics: &str,
) -> String {
    let (os, arch) = platform.split_once('-').unwrap_or((platform, "unknown"));
    let content = content_identity(check, selector, entries, tree_hash, change, against_a_base);
    let environment = environment_identity(
        CheckEnvironmentInput {
            os: os.to_string(),
            arch: arch.to_string(),
            executor_id: None,
            device_id: None,
            capabilities: vec![cairn_checkenv::keyed_identity_for(
                toolchain,
                verdict_runtime(check).instruments(),
            )],
            check_semantics_id: Some(check_semantics.to_string()),
            variable_names: verdict_environment_names(check),
        },
        |name| std::env::var(name).ok(),
    );
    combined_result_key(&content, &environment)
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
        let policy = cairn_config::project_settings::ExecutionProjectPolicy::default();
        let extras = HashMap::new();
        let make = |check: &CheckCommand,
                    policy: &cairn_config::project_settings::ExecutionProjectPolicy,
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
        narrow.narrow_memory_class = Some(cairn_config::project_settings::NarrowMemoryClass {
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
                "CAIRN_BUN_TESTS_OPTIONAL",
                "CAIRN_JJ_TESTS_OPTIONAL",
                "CAIRN_PYTHON_TESTS_OPTIONAL",
                "CAIRN_SYNC_TESTS_OPTIONAL",
                "CAIRN_TEST_SYNC_URL",
                "CAIRN_WRITE_PERMISSION_TESTS_OPTIONAL",
                "CUSTOM_FLAG"
            ]
        );
        let non_rust = command("command: bunx tsc --noEmit\n");
        assert!(verdict_environment_names(&non_rust).is_empty());
    }

    #[test]
    fn cross_targets_move_the_content_identity_and_only_when_declared() {
        let selector = crate::inputs::InputSelector::from_globs(&["a/**".to_string()]);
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
        let plain = identity("command: bun run x\nimpact: [a/**]\n");
        let digest = "a".repeat(64);
        let cross = identity(&format!(
            "command: bun run x\nimpact: [a/**]\nverdictPlatforms: [linux]\ncrossTargets:\n  - triple: x86_64-unknown-linux-gnu\n    hostOs: macos\n    sysrootDigest: {digest}\n"
        ));
        let other_digest = identity(&format!(
            "command: bun run x\nimpact: [a/**]\nverdictPlatforms: [linux]\ncrossTargets:\n  - triple: x86_64-unknown-linux-gnu\n    hostOs: macos\n    sysrootDigest: {}",
            "b".repeat(64)
        ));
        assert_ne!(plain, cross);
        assert_ne!(cross, other_digest);
    }

    #[test]
    fn tree_impact_changes_the_key_and_tree_full_does_not() {
        let selector = crate::inputs::InputSelector::from_globs(&["a/**".to_string()]);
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
                command_result_identity(
                    &check,
                    &selector,
                    None,
                    "tree",
                    "linux-x86_64",
                    tools,
                    None,
                    false,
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

use cairn_core_base::jj::GraphFileChange;
use std::collections::BTreeSet;

pub const EXECUTOR_PROTOCOL_CHECK: &str = "executor-protocol";

pub fn transport_paths(changed: &[GraphFileChange]) -> BTreeSet<&str> {
    changed
        .iter()
        .flat_map(|change| {
            std::iter::once(change.path.as_str()).chain(change.previous_path.as_deref())
        })
        .filter(|path| !path.is_empty())
        .collect()
}

pub fn needs_executor_base_content(check_name: &str) -> bool {
    check_name == EXECUTOR_PROTOCOL_CHECK
}

pub fn transport_for_check(check_name: &str, transport: &ContentTransport) -> ContentTransport {
    transport.only(|content_env| match content_env {
        BASE_CONTENT_CONTENT_ENV => needs_executor_base_content(check_name),
        LINT_BASELINE_CONTENT_ENV => crate::lint_baseline::subtracts_base_findings(check_name),
        _ => true,
    })
}

#[cfg(test)]
#[test]
fn each_check_is_sent_only_the_transports_it_reads() {
    use cairn_fleet::check_declaration::CHANGED_FILES_CONTENT_ENV;
    let whole: ContentTransport = [
        CHANGED_FILES_CONTENT_ENV,
        BASE_CONTENT_CONTENT_ENV,
        LINT_BASELINE_CONTENT_ENV,
    ]
    .map(|name| (name.to_string(), "payload".to_string()))
    .to_vec()
    .into();
    for (check, sent) in [
        (
            EXECUTOR_PROTOCOL_CHECK,
            vec![CHANGED_FILES_CONTENT_ENV, BASE_CONTENT_CONTENT_ENV],
        ),
        (
            "lint",
            vec![CHANGED_FILES_CONTENT_ENV, LINT_BASELINE_CONTENT_ENV],
        ),
        (
            "rust-lint",
            vec![CHANGED_FILES_CONTENT_ENV, LINT_BASELINE_CONTENT_ENV],
        ),
        ("rust-lint-macos", vec![CHANGED_FILES_CONTENT_ENV]),
        ("rust-fmt", vec![CHANGED_FILES_CONTENT_ENV]),
    ] {
        let scoped = transport_for_check(check, &whole);
        let names: Vec<_> = scoped.entries().into_iter().map(|(name, _)| name).collect();
        assert_eq!(names, sent, "{check}");
    }
}

pub fn check_platform_identity() -> String {
    format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)
}

pub fn check_toolchain_identity() -> &'static str {
    cairn_checkenv::keyed_toolchain_identity()
}

#[derive(Clone, Copy, Debug)]
pub enum ChangeBasis<'a> {
    Against {
        changed: &'a [GraphFileChange],
        base_entries: Option<&'a [(String, Option<String>)]>,
        base_findings: Option<&'a crate::lint_baseline::LintBaselines>,
    },
    Unknown,
}

#[derive(Clone, Copy, Debug)]
pub struct CheckChange<'a> {
    pub name: &'a str,
    pub basis: ChangeBasis<'a>,
}

impl<'a> CheckChange<'a> {
    pub fn unknown(name: &'a str) -> Self {
        Self {
            name,
            basis: ChangeBasis::Unknown,
        }
    }
}

pub fn is_base_relative(name: &str, check: &CheckCommand) -> bool {
    check.base_relative || needs_executor_base_content(name)
}

fn change_identity(
    check: &CheckCommand,
    selector: &InputSelector,
    change: CheckChange<'_>,
) -> Option<String> {
    if !is_base_relative(change.name, check) {
        return None;
    }
    let unformable = || format!("unformable:{}", uuid::Uuid::new_v4().simple());
    let ChangeBasis::Against {
        changed,
        base_entries,
        ..
    } = change.basis
    else {
        return Some(unformable());
    };
    let paths: Vec<&str> = transport_paths(changed)
        .into_iter()
        .filter(|path| selector.matches(path))
        .collect();
    let base_content = if needs_executor_base_content(change.name) {
        let Some(base_entries) = base_entries else {
            return Some(unformable());
        };
        Some(base_entries.to_vec())
    } else {
        None
    };
    Some(change_fingerprint(&paths, base_content.as_deref()))
}

fn judged_against_a_base(change: CheckChange<'_>) -> bool {
    let ChangeBasis::Against {
        base_findings: Some(baselines),
        ..
    } = change.basis
    else {
        return false;
    };
    baselines.for_check(change.name).is_some()
}

#[allow(clippy::too_many_arguments)]
pub fn check_command_identity(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    platform: &str,
    toolchain: &str,
    change: CheckChange<'_>,
    check_semantics: &str,
) -> String {
    let against_a_base = judged_against_a_base(change);
    let change = change_identity(check, selector, change);
    command_result_identity(
        check,
        selector,
        entries,
        tree_hash,
        platform,
        toolchain,
        change.as_deref(),
        against_a_base,
        check_semantics,
    )
}

pub fn check_result_key(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    platform: &str,
    toolchain: &str,
    change: CheckChange<'_>,
) -> String {
    check_command_identity(
        check,
        selector,
        entries,
        tree_hash,
        platform,
        toolchain,
        change,
        cairn_checkenv::check_semantics_identity(),
    )
}

pub fn check_input_hash(
    check: &CheckCommand,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    change: CheckChange<'_>,
) -> String {
    check_result_key(
        check,
        selector,
        entries,
        tree_hash,
        &check_platform_identity(),
        check_toolchain_identity(),
        change,
    )
}

#[cfg(test)]
mod base_relative_key_tests;

pub const EXECUTOR_PROTOCOL_SOURCE: &str = "src-tauri/os/cairn-common/src/executor_protocol.rs";
pub const EXECUTOR_WIRE_POLICY_FILE: &str = "scripts/executor-wire-paths.json";

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutorWirePolicy {
    protocol_source: String,
    wire_behavior_paths: Vec<String>,
    non_wire_runtime_paths: Vec<String>,
    process_path_renames: Vec<(String, String)>,
}

pub fn executor_wire_policy(
    objects: &cairn_vcs::jj::ObjectReader,
    head: &str,
    base: &str,
) -> Result<ExecutorWirePolicy, String> {
    let load = || -> Result<ExecutorWirePolicy, String> {
        for commit in [head, base] {
            let Some(bytes) = objects.read_commit_file(commit, EXECUTOR_WIRE_POLICY_FILE)? else {
                continue;
            };
            return serde_json::from_slice(&bytes).map_err(|error| error.to_string());
        }
        Err(format!("absent from head {head} and base {base}"))
    };
    load().map_err(|error| format!("{EXECUTOR_WIRE_POLICY_FILE}: {error}"))
}

#[cfg(test)]
fn test_wire_policy() -> ExecutorWirePolicy {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .join(EXECUTOR_WIRE_POLICY_FILE);
    let policy = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    serde_json::from_str(&policy).unwrap()
}

pub fn executor_base_content_paths(
    policy: &ExecutorWirePolicy,
    changed: &[GraphFileChange],
) -> BTreeSet<String> {
    let mut paths = BTreeSet::from([policy.protocol_source.clone()]);
    for path in transport_paths(changed)
        .into_iter()
        .filter(|path| {
            path.ends_with(".rs")
                && !policy
                    .non_wire_runtime_paths
                    .iter()
                    .any(|excluded| excluded == path)
                && policy
                    .wire_behavior_paths
                    .iter()
                    .any(|wire| path == wire || path.starts_with(wire))
        })
        .map(|path| path.to_string())
    {
        if let Some((current, legacy)) = policy
            .process_path_renames
            .iter()
            .find(|(current, _)| path.starts_with(current))
        {
            paths.insert(path.replacen(current, legacy, 1));
        }
        paths.insert(path);
    }
    paths
}

#[cfg(test)]
mod executor_base_content_tests;

use crate::inputs::ResolvedInputs;
use crate::selection::whole_suite_command;

pub fn check_input_hashes(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    basis: ChangeBasis<'_>,
) -> HashMap<String, String> {
    check_input_hashes_under_semantics(
        checks,
        inputs,
        entries,
        tree_hash,
        basis,
        cairn_checkenv::check_semantics_identity(),
    )
}

pub fn check_input_hashes_under_semantics(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    basis: ChangeBasis<'_>,
    check_semantics: &str,
) -> HashMap<String, String> {
    let platform = check_platform_identity();
    checks
        .iter()
        .map(|(name, check)| {
            (
                name.clone(),
                check_command_identity(
                    check,
                    inputs.for_check(name),
                    entries,
                    tree_hash,
                    &platform,
                    check_toolchain_identity(),
                    CheckChange { name, basis },
                    check_semantics,
                ),
            )
        })
        .collect()
}

pub fn whole_suite_input_hashes(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    basis: ChangeBasis<'_>,
) -> HashMap<String, String> {
    let platform = check_platform_identity();
    checks
        .iter()
        .filter_map(|(name, check)| {
            let command = whole_suite_command(check)
                .ok()
                .filter(|command| *command != check.command)?;
            Some((
                name.clone(),
                check_result_key_for_executed_command(
                    check,
                    &command,
                    inputs.for_check(name),
                    entries,
                    tree_hash,
                    &platform,
                    check_toolchain_identity(),
                    CheckChange { name, basis },
                ),
            ))
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub fn check_result_key_for_executed_command(
    check: &CheckCommand,
    command: &str,
    selector: &InputSelector,
    entries: Option<&[(String, String)]>,
    tree_hash: &str,
    platform: &str,
    toolchain: &str,
    change: CheckChange<'_>,
) -> String {
    let mut executed = check.clone();
    executed.command = command.to_string();
    check_result_key(
        &executed, selector, entries, tree_hash, platform, toolchain, change,
    )
}
