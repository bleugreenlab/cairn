use cairn_common::duration::parse_duration_ms;
use cairn_common::executor_protocol::{CellCommandClass, ExecutorSelector};
use cairn_common::wire_vocabulary::{parse_platform, reduce_platforms, QUALIFIED_PLATFORMS};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BaseMergeAuthority {
    Agents,
    Operator,
}

impl BaseMergeAuthority {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "agents" => Some(Self::Agents),
            "operator" => Some(Self::Operator),
            _ => None,
        }
    }

    pub fn from_stored(value: &str) -> Self {
        Self::parse(value).unwrap_or(Self::Operator)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agents => "agents",
            Self::Operator => "operator",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HumanBaseMergePolicyState {
    Disabled,
    Enabled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "availability", rename_all = "snake_case")]
pub enum HumanBaseMergePolicyReadState {
    Available { policy: HumanBaseMergePolicy },
    Unavailable { reason: HumanBaseMergePolicyError },
}

impl HumanBaseMergePolicyReadState {
    pub fn from_stored(value: &str) -> Self {
        match HumanBaseMergePolicy::parse(value) {
            Ok(policy) => Self::Available { policy },
            Err(reason) => Self::Unavailable { reason },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HumanBaseMergePolicy {
    pub version: u32,
    pub state: HumanBaseMergePolicyState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_enrollment_id: Option<String>,
}

impl HumanBaseMergePolicy {
    pub const POLICY_ID: &'static str = "human-base-merge";

    pub const DISABLED_V1: Self = Self {
        version: 1,
        state: HumanBaseMergePolicyState::Disabled,
        approval_enrollment_id: None,
    };

    pub fn enabled_v1(approval_enrollment_id: impl Into<String>) -> Self {
        Self {
            version: 1,
            state: HumanBaseMergePolicyState::Enabled,
            approval_enrollment_id: Some(approval_enrollment_id.into()),
        }
    }

    pub fn parse(value: &str) -> Result<Self, HumanBaseMergePolicyError> {
        let policy: Self =
            serde_json::from_str(value).map_err(|_| HumanBaseMergePolicyError::InvalidEncoding)?;
        if policy.version != 1 {
            return Err(HumanBaseMergePolicyError::UnsupportedVersion(
                policy.version,
            ));
        }
        let names_a_phone = policy
            .approval_enrollment_id
            .as_deref()
            .is_some_and(|id| !id.trim().is_empty());
        if names_a_phone != policy.is_enabled()
            || (policy.approval_enrollment_id.is_some() && !names_a_phone)
        {
            return Err(HumanBaseMergePolicyError::InconsistentSelection);
        }
        Ok(policy)
    }

    pub fn is_enabled(&self) -> bool {
        self.state == HumanBaseMergePolicyState::Enabled
    }

    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("a policy always serializes")
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "reason", content = "version", rename_all = "snake_case")]
pub enum HumanBaseMergePolicyError {
    InvalidEncoding,
    UnsupportedVersion(u32),
    InconsistentSelection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub id: String,
    #[serde(default)]
    pub settings_revision: Option<ProjectSettingsRevision>,
    #[serde(default)]
    pub settings_error: Option<String>,
    #[serde(default)]
    pub settings_branch_notice: Option<String>,
    pub workspace_id: String,
    pub name: String,
    pub key: String,
    pub repo_path: String,
    pub context: String,
    pub docs_enabled: bool,
    pub default_branch: String,
    pub human_base_merge_policy: HumanBaseMergePolicyReadState,
    pub next_issue_number: i32,
    pub setup_commands: Option<String>,
    pub terminal_commands: Option<String>,
    pub checks: Option<String>,
    pub materialization_populate: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub hidden: bool,
    pub is_workspace: bool,
    #[serde(default)]
    pub upstream_full_name: Option<String>,
    #[serde(default)]
    pub upstream_default_branch: Option<String>,
    #[serde(default)]
    pub upstream_tracking: bool,
    #[serde(default)]
    pub upstream_auto_sync: bool,
    #[serde(default)]
    pub unsupported_checks: BTreeMap<String, UnsupportedCheck>,
    #[serde(default)]
    pub batched_merge: crate::BatchedMergeSettings,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectSettingsRevision {
    pub branch: String,
    pub commit: String,
    pub checkout_differs: bool,
}

pub const VERDICT_PLATFORMS: &[&str] = &["macos", "linux", "windows"];

fn deserialize_verdict_platforms<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;

    let Some(declared) = Option::<Vec<String>>::deserialize(deserializer)? else {
        return Ok(None);
    };
    let mut platforms = Vec::with_capacity(declared.len());
    for value in declared {
        if value.trim().is_empty() {
            return Err(D::Error::custom(
                "verdictPlatforms entries must not be blank",
            ));
        }
        platforms.push(
            parse_platform(&value).map_err(|error| {
                D::Error::custom(format!("unsupported verdict platform: {error}"))
            })?,
        );
    }
    Ok(Some(reduce_platforms(platforms)))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectRemoteStatus {
    pub has_remote: bool,
    pub remote_url: Option<String>,
    pub is_workspace: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct TerminalCommand {
    pub name: String,
    pub command: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreateProjectConfigSource {
    #[default]
    Workspace,
    InTree,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateProject {
    pub id: Option<String>,
    pub name: String,
    pub key: String,
    pub repo_path: String,
    #[serde(default)]
    pub config_source: CreateProjectConfigSource,
    #[serde(skip_deserializing, default)]
    pub upstream: Option<ProjectUpstream>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectUpstream {
    pub full_name: String,
    pub default_branch: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateProject {
    pub id: String,
    pub observed_revision: Option<String>,
    pub setup_commands: Option<Vec<String>>,
    pub terminal_commands: Option<Vec<TerminalCommand>>,
    pub checks: Option<HashMap<String, CheckCommand>>,
    pub materialization_populate: Option<PopulateConfig>,
    pub batched_merge: Option<crate::BatchedMergeSettings>,
    pub default_branch: Option<String>,
    pub human_base_merge_policy: Option<HumanBaseMergePolicy>,
}

#[cfg(test)]
mod human_base_merge_policy_tests {
    use super::*;

    #[test]
    fn policy_is_closed_versioned_and_explicitly_disabled() {
        let encoded = serde_json::to_string(&HumanBaseMergePolicy::DISABLED_V1).unwrap();
        assert_eq!(
            HumanBaseMergePolicy::parse(&encoded).unwrap(),
            HumanBaseMergePolicy::DISABLED_V1
        );
        assert_eq!(
            HumanBaseMergePolicy::parse(r#"{"version":2,"state":"disabled"}"#),
            Err(HumanBaseMergePolicyError::UnsupportedVersion(2))
        );
        assert_eq!(
            HumanBaseMergePolicy::parse(r#"{"version":1,"state":"unknown"}"#),
            Err(HumanBaseMergePolicyError::InvalidEncoding)
        );
    }

    #[test]
    fn enabling_names_exactly_one_phone_and_disabling_names_none() {
        let enabled = HumanBaseMergePolicy::enabled_v1("cae_1");
        let encoded = enabled.encode();
        assert_eq!(HumanBaseMergePolicy::parse(&encoded).unwrap(), enabled);

        for inconsistent in [
            r#"{"version":1,"state":"enabled"}"#,
            r#"{"version":1,"state":"enabled","approval_enrollment_id":"  "}"#,
            r#"{"version":1,"state":"disabled","approval_enrollment_id":"cae_1"}"#,
            r#"{"version":1,"state":"disabled","approval_enrollment_id":""}"#,
        ] {
            assert_eq!(
                HumanBaseMergePolicy::parse(inconsistent),
                Err(HumanBaseMergePolicyError::InconsistentSelection),
                "{inconsistent}"
            );
            assert!(matches!(
                HumanBaseMergePolicyReadState::from_stored(inconsistent),
                HumanBaseMergePolicyReadState::Unavailable { .. }
            ));
        }
    }
}

pub use cairn_cell::PopulateConfig;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CheckCommand {
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compile_evidence: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub impact: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<CheckScopeSelector>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub main_impact: Vec<String>,
    #[serde(
        default = "default_check_policy",
        skip_serializing_if = "is_default_check_policy"
    )]
    pub policy: CheckPolicy,
    #[serde(
        default = "default_check_when",
        skip_serializing_if = "is_default_check_when"
    )]
    pub when: CheckWhen,
    #[serde(
        default = "default_check_resource_class",
        skip_serializing_if = "is_default_check_resource_class"
    )]
    pub resource_class: CheckResourceClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_executor_selector"
    )]
    pub executor: Option<ExecutorSelector>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verdict_environment: Vec<String>,

    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_verdict_platforms"
    )]
    pub verdict_platforms: Option<Vec<String>>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cross_targets: Vec<CrossTarget>,

    #[serde(default, skip_serializing_if = "is_not_check_fixer")]
    pub fixes: bool,

    #[serde(default, skip_serializing_if = "is_not_base_relative")]
    pub base_relative: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_cadence: Option<MainCadence>,

    #[serde(default, skip_serializing_if = "CheckTree::is_full")]
    pub tree: CheckTree,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub narrow_memory_class: Option<NarrowMemoryClass>,
}

impl CheckCommand {
    pub fn compile_evidence_enabled(&self) -> bool {
        self.compile_evidence
            .unwrap_or_else(|| CellCommandClass::classify(&self.command).compiles_rust())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CrossTarget {
    pub triple: String,
    pub host_os: String,
    pub sysroot_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct NarrowMemoryClass {
    pub excludes_crates: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excludes_selected: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CheckTree {
    #[default]
    Full,
    Impact,
}

impl CheckTree {
    pub fn is_full(&self) -> bool {
        *self == CheckTree::Full
    }

    pub fn as_str(self) -> &'static str {
        match self {
            CheckTree::Full => "full",
            CheckTree::Impact => "impact",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MainCadence {
    pub platforms: Vec<String>,
    pub notify: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_interval: Option<MainCadenceInterval>,
}

impl MainCadence {
    pub const DEFAULT_MIN_INTERVAL_MS: i64 = 30 * 60 * 1000;

    pub fn min_interval_ms(&self) -> i64 {
        self.min_interval.as_ref().map_or(
            Self::DEFAULT_MIN_INTERVAL_MS,
            MainCadenceInterval::as_millis,
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "String", into = "String")]
pub struct MainCadenceInterval(i64);

impl MainCadenceInterval {
    pub fn as_millis(&self) -> i64 {
        self.0
    }
}

impl TryFrom<String> for MainCadenceInterval {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let ms = i64::try_from(parse_duration_ms(&value)?).map_err(|_| "duration too large")?;
        if ms == 0 {
            return Err("minInterval must be positive".into());
        }
        Ok(Self(ms))
    }
}

impl From<MainCadenceInterval> for String {
    fn from(value: MainCadenceInterval) -> Self {
        format!("{}ms", value.0)
    }
}

// WHY: a retired build-slot scalar under executor is tolerated and dropped on the
// next rewrite; one stale line would otherwise fail every check in the project.
fn deserialize_executor_selector<'de, D>(
    deserializer: D,
) -> Result<Option<ExecutorSelector>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Declared {
        Selector(ExecutorSelector),
        Retired(
            #[allow(
                dead_code,
                reason = "typed as a string so a malformed selector object still errors; the value is never read"
            )]
            String,
        ),
    }
    Ok(match Option::<Declared>::deserialize(deserializer)? {
        Some(Declared::Selector(selector)) => Some(selector),
        Some(Declared::Retired(_)) | None => None,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum CheckScopeSelector {
    One(String),
    Many(Vec<String>),
}

impl CheckScopeSelector {
    pub fn tokens(&self) -> Vec<String> {
        match self {
            CheckScopeSelector::One(token) => vec![token.clone()],
            CheckScopeSelector::Many(tokens) => tokens.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CheckPolicy {
    Advisory,
    Gate,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CheckResourceClass {
    Shared,
    Exclusive,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CheckWhen {
    Write,
    #[serde(alias = "idle")]
    Review,
    Handoff,
    Batch,
    Main,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BatchCadenceContext {
    pub batched_merge_enabled: bool,
    pub is_batch_issue: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BranchCadence {
    Write,
    Review,
    Handoff,
    Batch,
    OnRequest,
}

fn default_check_policy() -> CheckPolicy {
    CheckPolicy::Advisory
}

fn is_default_check_policy(policy: &CheckPolicy) -> bool {
    *policy == default_check_policy()
}

fn default_check_resource_class() -> CheckResourceClass {
    CheckResourceClass::Shared
}

fn is_default_check_resource_class(resource_class: &CheckResourceClass) -> bool {
    *resource_class == default_check_resource_class()
}

fn is_not_check_fixer(fixes: &bool) -> bool {
    !*fixes
}

fn is_not_base_relative(base_relative: &bool) -> bool {
    !*base_relative
}

fn default_check_when() -> CheckWhen {
    CheckWhen::Write
}

fn is_default_check_when(when: &CheckWhen) -> bool {
    *when == default_check_when()
}

impl CheckPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            CheckPolicy::Advisory => "advisory",
            CheckPolicy::Gate => "gate",
        }
    }
}

impl CheckResourceClass {
    pub fn as_str(self) -> &'static str {
        match self {
            CheckResourceClass::Shared => "shared",
            CheckResourceClass::Exclusive => "exclusive",
        }
    }
}

impl CheckWhen {
    pub fn as_str(self) -> &'static str {
        match self {
            CheckWhen::Write => "write",
            CheckWhen::Review => "review",
            CheckWhen::Handoff => "handoff",
            CheckWhen::Batch => "batch",
            CheckWhen::Main => "main",
        }
    }

    pub fn on_branch(self, context: BatchCadenceContext) -> BranchCadence {
        match self {
            CheckWhen::Write => BranchCadence::Write,
            CheckWhen::Review => BranchCadence::Review,
            CheckWhen::Handoff => BranchCadence::Handoff,
            CheckWhen::Batch if !context.batched_merge_enabled => BranchCadence::Handoff,
            CheckWhen::Batch if context.is_batch_issue => BranchCadence::Batch,
            CheckWhen::Batch | CheckWhen::Main => BranchCadence::OnRequest,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UnsupportedCheck {
    pub field: String,
    pub value: String,
    pub known: Vec<String>,
    pub notice: String,
    #[serde(skip)]
    pub declared: serde_yaml::Value,
}

impl UnsupportedCheck {
    fn new(field: &str, value: String, known: Vec<String>, declared: serde_yaml::Value) -> Self {
        let mut notice =
            format!("needs a newer Cairn: `{field}: {value}` is not understood by this build");
        if !known.is_empty() {
            notice.push_str(&format!(" (it knows {})", known.join(", ")));
        }
        Self {
            field: field.to_string(),
            value,
            known,
            notice,
            declared,
        }
    }

    fn unknown_key(
        key: &str,
        value: String,
        known: Vec<String>,
        declared: serde_yaml::Value,
    ) -> Self {
        Self {
            field: key.to_string(),
            value,
            known,
            notice: format!(
                "needs a newer Cairn, or the key is misspelled: `{key}` is not a check key this \
                 build understands"
            ),
            declared,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckVocabulary {
    pub keys: Vec<String>,
    pub policy: Vec<String>,
    pub when: Vec<String>,
    pub resource_class: Vec<String>,
    pub tree: Vec<String>,
    pub verdict_platforms: Vec<String>,
}

impl CheckVocabulary {
    pub fn this_build() -> Self {
        Self {
            keys: serde_fields::<CheckCommand>(),
            policy: serde_variants::<CheckPolicy>(),
            when: serde_variants::<CheckWhen>(),
            resource_class: serde_variants::<CheckResourceClass>(),
            tree: serde_variants::<CheckTree>(),
            verdict_platforms: VERDICT_PLATFORMS
                .iter()
                .chain(&QUALIFIED_PLATFORMS)
                .map(|p| p.to_string())
                .collect(),
        }
    }

    fn set_aside(&self, declared: &serde_yaml::Value) -> Option<UnsupportedCheck> {
        let unsupported = |field: &str, value: String, known: Vec<String>| {
            Some(UnsupportedCheck::new(field, value, known, declared.clone()))
        };
        let entry = declared.as_mapping()?;
        if let Some(value) = entry.get("runtime") {
            let mut retired = UnsupportedCheck::unknown_key(
                "runtime",
                render_inline(value),
                self.keys.clone(),
                declared.clone(),
            );
            retired.notice =
                "`runtime` is retired; declare host toolchains in `executor.requiredToolchains`"
                    .into();
            return Some(retired);
        }
        for (field, known) in [
            ("policy", &self.policy),
            ("when", &self.when),
            ("resourceClass", &self.resource_class),
            ("tree", &self.tree),
        ] {
            if let Some(serde_yaml::Value::String(value)) = entry.get(field) {
                if !known.contains(value) {
                    return unsupported(field, value.clone(), known.clone());
                }
            }
        }
        if let Some(serde_yaml::Value::Sequence(platforms)) = entry.get("verdictPlatforms") {
            for platform in platforms {
                let serde_yaml::Value::String(value) = platform else {
                    continue;
                };
                let normalized =
                    parse_platform(value).unwrap_or_else(|_| value.trim().to_ascii_lowercase());
                if !normalized.is_empty() && !self.verdict_platforms.contains(&normalized) {
                    return unsupported(
                        "verdictPlatforms",
                        value.clone(),
                        self.verdict_platforms.clone(),
                    );
                }
            }
        }
        if let Some(executor) = entry.get("executor") {
            let readable = deserialize_executor_selector(executor.clone())
                .is_ok_and(|selector| selector.is_none_or(|s| s.validate_platform().is_ok()));
            if !readable {
                return unsupported("executor", render_inline(executor), Vec::new());
            }
        }
        entry.iter().find_map(|(key, value)| {
            let key = key.as_str()?;
            (!self.keys.iter().any(|known| known == key)).then(|| {
                UnsupportedCheck::unknown_key(
                    key,
                    render_inline(value),
                    self.keys.clone(),
                    declared.clone(),
                )
            })
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DeclaredCheck {
    Supported(Box<CheckCommand>),
    Unsupported(UnsupportedCheck),
}

pub fn read_declared_check(
    declared: serde_yaml::Value,
    vocabulary: &CheckVocabulary,
) -> Result<DeclaredCheck, serde_yaml::Error> {
    if let Some(unsupported) = vocabulary.set_aside(&declared) {
        return Ok(DeclaredCheck::Unsupported(unsupported));
    }
    // WHY: parse from text, not the Value: a Value already types a plain false or 1800
    // as bool or number, which a String field refuses.
    let text = serde_yaml::to_string(&declared)?;
    serde_yaml::from_str(&text).map(|check| DeclaredCheck::Supported(Box::new(check)))
}

fn render_inline(value: &serde_yaml::Value) -> String {
    match value {
        serde_yaml::Value::String(value) => value.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| {
            serde_yaml::to_string(other)
                .unwrap_or_default()
                .trim()
                .to_string()
        }),
    }
}

fn serde_variants<T: serde::de::DeserializeOwned>() -> Vec<String> {
    serde_names::<T>("a check vocabulary field is a derived serde enum")
}

fn serde_fields<T: serde::de::DeserializeOwned>() -> Vec<String> {
    serde_names::<T>("a check entry is a derived serde struct")
}

fn serde_names<T: serde::de::DeserializeOwned>(expectation: &str) -> Vec<String> {
    use serde::de::{Error, Visitor};

    struct Probe<'a>(&'a mut Option<&'static [&'static str]>);

    impl<'de> serde::Deserializer<'de> for Probe<'_> {
        type Error = serde::de::value::Error;

        fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
            Err(Self::Error::custom("not a derived enum or struct"))
        }

        fn deserialize_enum<V: Visitor<'de>>(
            self,
            _name: &'static str,
            variants: &'static [&'static str],
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            *self.0 = Some(variants);
            Err(Self::Error::custom("variants captured"))
        }

        fn deserialize_struct<V: Visitor<'de>>(
            self,
            _name: &'static str,
            fields: &'static [&'static str],
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            *self.0 = Some(fields);
            Err(Self::Error::custom("fields captured"))
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map identifier ignored_any
        }
    }

    let mut names = None;
    let _ = T::deserialize(Probe(&mut names));
    names
        .expect(expectation)
        .iter()
        .map(|name| name.to_string())
        .collect()
}

#[cfg(test)]
mod check_vocabulary_tests {
    use super::*;

    fn entry(yaml: &str) -> serde_yaml::Value {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn compile_evidence_defaults_to_the_declared_command_and_accepts_boolean_overrides() {
        let vocabulary = CheckVocabulary::this_build();
        for (yaml, declared, enabled) in [
            ("command: cargo check\n", None, true),
            (
                "command: bun run build\nfullCommand: cargo check\n",
                None,
                false,
            ),
            (
                "command: bun run opaque\ncompileEvidence: true\n",
                Some(true),
                true,
            ),
            (
                "command: cargo test\ncompileEvidence: false\n",
                Some(false),
                false,
            ),
        ] {
            let DeclaredCheck::Supported(check) =
                read_declared_check(entry(yaml), &vocabulary).unwrap()
            else {
                panic!("{yaml} must be supported");
            };
            assert_eq!(check.compile_evidence, declared, "{yaml}");
            assert_eq!(check.compile_evidence_enabled(), enabled, "{yaml}");
            assert_eq!(
                serde_json::to_value(&check).unwrap().get("compileEvidence"),
                declared.map(serde_json::Value::Bool).as_ref(),
                "{yaml}"
            );
        }
    }

    #[test]
    fn retired_runtime_names_its_replacement() {
        let vocabulary = CheckVocabulary::this_build();
        assert!(!vocabulary.keys.iter().any(|key| key == "runtime"));
        let DeclaredCheck::Unsupported(retired) =
            read_declared_check(entry("command: x\nruntime: [bun]\n"), &vocabulary).unwrap()
        else {
            panic!("runtime must be refused");
        };
        assert_eq!(retired.field, "runtime");
        assert!(retired.notice.contains("executor.requiredToolchains"));
    }

    #[test]
    fn a_batch_check_round_trips_and_follows_its_branch_context() {
        let DeclaredCheck::Supported(check) = read_declared_check(
            entry("command: x\nwhen: batch\n"),
            &CheckVocabulary::this_build(),
        )
        .unwrap() else {
            panic!("`when: batch` must be supported");
        };
        assert_eq!(check.when, CheckWhen::Batch);
        assert_eq!(check.when.as_str(), "batch");
        assert_eq!(serde_json::to_value(check.when).unwrap(), "batch");

        for (batched_merge_enabled, is_batch_issue, expected) in [
            (false, false, BranchCadence::Handoff),
            (false, true, BranchCadence::Handoff),
            (true, false, BranchCadence::OnRequest),
            (true, true, BranchCadence::Batch),
        ] {
            let context = BatchCadenceContext {
                batched_merge_enabled,
                is_batch_issue,
            };
            assert_eq!(CheckWhen::Batch.on_branch(context), expected, "{context:?}");
            for (when, unchanged) in [
                (CheckWhen::Write, BranchCadence::Write),
                (CheckWhen::Review, BranchCadence::Review),
                (CheckWhen::Handoff, BranchCadence::Handoff),
                (CheckWhen::Main, BranchCadence::OnRequest),
            ] {
                assert_eq!(when.on_branch(context), unchanged, "{when:?} {context:?}");
            }
        }
    }

    #[test]
    fn every_known_word_parses_under_the_real_enum() {
        let vocabulary = CheckVocabulary::this_build();
        for (field, words) in [
            ("policy", &vocabulary.policy),
            ("when", &vocabulary.when),
            ("resourceClass", &vocabulary.resource_class),
            ("tree", &vocabulary.tree),
        ] {
            for word in words {
                let declared = entry(&format!("command: x\n{field}: {word}\n"));
                assert!(
                    matches!(
                        read_declared_check(declared, &vocabulary),
                        Ok(DeclaredCheck::Supported(_))
                    ),
                    "{field}: {word}"
                );
            }
        }
    }

    #[test]
    fn a_word_this_build_lacks_sets_the_check_aside_with_its_value() {
        let declared = entry("command: cargo check\nwhen: landing\nbudgetSeconds: 600\n");
        let DeclaredCheck::Unsupported(unsupported) =
            read_declared_check(declared.clone(), &CheckVocabulary::this_build()).unwrap()
        else {
            panic!("`when: landing` must be unsupported under a build without it");
        };
        assert_eq!(unsupported.field, "when");
        assert_eq!(unsupported.value, "landing");
        assert_eq!(unsupported.declared, declared);
    }

    #[test]
    fn a_verdict_platform_may_name_an_architecture() {
        let vocabulary = CheckVocabulary::this_build();
        for (declared, read) in [
            ("[linux/x86_64]", &["linux/x86_64"][..]),
            (
                "[Linux/amd64, macos/arm64]",
                &["linux/x86_64", "macos/aarch64"],
            ),
            ("[linux/x86_64, linux]", &["linux"]),
        ] {
            let yaml = format!("command: x\nverdictPlatforms: {declared}\n");
            let DeclaredCheck::Supported(check) =
                read_declared_check(entry(&yaml), &vocabulary).unwrap()
            else {
                panic!("{yaml} must be supported");
            };
            assert_eq!(check.verdict_platforms.unwrap(), read, "{declared}");
        }
        for yaml in [
            "command: x\nverdictPlatforms: [linux/riscv64]\n",
            "command: x\nverdictPlatforms: [macos/x86_64]\n",
            "command: x\nexecutor: {os: linux, arch: riscv64}\n",
            "command: x\nexecutor: {name: fedora, arch: x86_64}\n",
        ] {
            assert!(
                matches!(
                    read_declared_check(entry(yaml), &vocabulary).unwrap(),
                    DeclaredCheck::Unsupported(_)
                ),
                "{yaml}"
            );
        }
    }

    #[test]
    fn every_closed_field_is_covered() {
        let vocabulary = CheckVocabulary::this_build();
        for (yaml, field, value) in [
            ("command: x\npolicy: blocking\n", "policy", "blocking"),
            ("command: x\nwhen: nightly\n", "when", "nightly"),
            ("command: x\nresourceClass: gpu\n", "resourceClass", "gpu"),
            ("command: x\ntree: sparse\n", "tree", "sparse"),
            (
                "command: x\nverdictPlatforms: [linux, freebsd]\n",
                "verdictPlatforms",
                "freebsd",
            ),
        ] {
            let DeclaredCheck::Unsupported(unsupported) =
                read_declared_check(entry(yaml), &vocabulary).unwrap()
            else {
                panic!("{yaml} must be unsupported");
            };
            assert_eq!(
                (unsupported.field.as_str(), unsupported.value.as_str()),
                (field, value)
            );
        }

        let DeclaredCheck::Unsupported(executor) = read_declared_check(
            entry(
                "command: x\nexecutor:\n  containment:\n    processClass: quantum\n    edges: []\n",
            ),
            &vocabulary,
        )
        .unwrap() else {
            panic!("a selector this build cannot read must be unsupported");
        };
        assert_eq!(executor.field, "executor");
        assert!(executor.value.contains("quantum"), "{}", executor.value);
    }

    #[test]
    fn a_plain_scalar_reads_as_a_string_where_the_field_wants_one() {
        let vocabulary = CheckVocabulary::this_build();
        for (yaml, command) in [
            ("command: false\n", "false"),
            ("command: 7\n", "7"),
            ("command: 'false'\n", "false"),
        ] {
            let Ok(DeclaredCheck::Supported(check)) = read_declared_check(entry(yaml), &vocabulary)
            else {
                panic!("{yaml} must read as a supported check");
            };
            assert_eq!(check.command, command, "{yaml}");
        }
    }

    #[test]
    fn a_malformed_entry_is_still_an_error() {
        let vocabulary = CheckVocabulary::this_build();
        assert!(read_declared_check(entry("when: review\n"), &vocabulary).is_err());
        assert!(read_declared_check(entry("command: x\nwhen: 3\n"), &vocabulary).is_err());
        assert!(matches!(
            read_declared_check(entry("command: x\nexecutor: build-slot\n"), &vocabulary),
            Ok(DeclaredCheck::Supported(_))
        ));
    }

    #[test]
    fn a_key_this_build_does_not_know_sets_the_check_aside() {
        let mut older = CheckVocabulary::this_build();
        older.keys.retain(|key| key != "fixes");
        let declared = entry("command: cargo check\nfixes: true\n");
        let DeclaredCheck::Unsupported(unsupported) =
            read_declared_check(declared.clone(), &older).unwrap()
        else {
            panic!("a key the build lacks must set the check aside");
        };
        assert_eq!(
            (unsupported.field.as_str(), unsupported.value.as_str()),
            ("fixes", "true")
        );
        assert_eq!(unsupported.declared, declared);
        assert!(matches!(
            read_declared_check(declared, &CheckVocabulary::this_build()),
            Ok(DeclaredCheck::Supported(_))
        ));
    }

    #[test]
    fn a_build_before_main_impact_sets_a_check_that_declares_it_aside() {
        let mut older = CheckVocabulary::this_build();
        older.keys.retain(|key| key != "mainImpact");
        let declared = entry("command: cargo test\nimpact: [src/**]\nmainImpact: [docs/**]\n");
        let DeclaredCheck::Unsupported(unsupported) =
            read_declared_check(declared.clone(), &older).unwrap()
        else {
            panic!("a build without mainImpact must set the check aside");
        };
        assert_eq!(unsupported.field, "mainImpact");
        let Ok(DeclaredCheck::Supported(check)) =
            read_declared_check(declared, &CheckVocabulary::this_build())
        else {
            panic!("this build reads mainImpact");
        };
        assert_eq!(check.main_impact, vec!["docs/**"]);
    }
}
