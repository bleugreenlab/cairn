//! Project settings parsed from the explicitly selected configuration source.
//!
//! Preparation is pure. InTree persistence stays here; authenticated Workspace
//! publication belongs to core's append-only project-config store.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::io::Write;
use std::sync::{Mutex, OnceLock};

pub use super::contextual_packages::{
    ContextualPackageKind, ContextualPackageRef, ContextualPackagesConfig,
};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use crate::models::{Preset, TerminalCommand};
use crate::project_reference::ProjectReference;
use crate::project_source::{ProjectConfigSource, Revision};

/// The frontend roots served by a branch preview and fingerprinted for freshness.
pub const PREVIEW_UI_TREE: &[&str] = &["src", "packages/ui"];

/// Opt-in preview relevance policy. Within this section, missing fields retain
/// the default frontend impact policy. It marks which diffs a preview is
/// relevant to and holds nothing: no value here can make a preview gate a
/// merge (`docs/previews.md`).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreviewSettings {
    #[serde(default)]
    pub required: PreviewRequiredSettings,
}

/// `previews.required`: the historical key name for the globs that mark a diff
/// as one a preview is relevant to. It requires nothing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreviewRequiredSettings {
    #[serde(default = "default_preview_impact")]
    pub impact: Vec<String>,
    #[serde(default = "default_preview_exclude")]
    pub exclude: Vec<String>,
}

fn default_preview_impact() -> Vec<String> {
    PREVIEW_UI_TREE
        .iter()
        .map(|root| format!("{root}/**"))
        .collect()
}

fn default_preview_exclude() -> Vec<String> {
    vec!["**/*.test.*".into(), "**/__tests__/**".into()]
}

impl PreviewRequiredSettings {
    pub fn validate(&self) -> Result<(), String> {
        for pattern in &self.impact {
            let prefix = pattern.split(['*', '?', '[', '{']).next().unwrap_or("");
            if !PREVIEW_UI_TREE
                .iter()
                .any(|root| pattern.as_str() == *root || prefix.starts_with(&format!("{root}/")))
            {
                return Err(format!(
                    "previews.required.impact: glob `{pattern}` is outside the served UI roots: {}; impact may only narrow these trees",
                    PREVIEW_UI_TREE.join(", ")
                ));
            }
            validate_repo_glob(pattern)
                .map_err(|error| format!("previews.required.impact: {error}"))?;
        }
        for pattern in &self.exclude {
            validate_repo_glob(pattern)
                .map_err(|error| format!("previews.required.exclude: {error}"))?;
        }
        Ok(())
    }
}

impl Default for PreviewRequiredSettings {
    fn default() -> Self {
        Self {
            impact: default_preview_impact(),
            exclude: default_preview_exclude(),
        }
    }
}

/// Executor materialization settings.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MaterializationSettings {
    /// Legacy field — deserialized for migration but not re-serialized.
    #[serde(default, skip_serializing)]
    seed_ignored: Option<bool>,
    /// Rules for populating gitignored paths into executor materializations, grouped by strategy.
    #[serde(default, skip_serializing_if = "PopulateConfig::is_empty")]
    pub populate: PopulateConfig,
}

// The check/materialization-populate config value types now live in `models::project`
// (pure serde data, no upward dependency on config). Re-exported here so every
// `project_settings::CheckCommand`-style path keeps resolving.
use crate::models::{read_declared_check, DeclaredCheck};
pub use crate::models::{
    CheckCommand, CheckPolicy, CheckResourceClass, CheckScopeSelector, CheckTree, CheckVocabulary,
    CheckWhen, MainCadence, NarrowMemoryClass, PopulateConfig, UnsupportedCheck,
};
pub use cairn_domain::merge_queue::{
    BatchSizing, BreakerPolicy, ConfigDuration, MergeQueueLaneDecl, MergeQueueLaneRole,
    MergeQueuePlatformTrigger, MergeQueueSelection, MergeQueueSettings, PlatformWaitPolicy,
    SizingSignal,
};

/// Policy for a future upstream contribution, separate from normal project checks.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionSettings {
    pub body: ContributionBody,
    pub human_fields: Vec<ContributionHumanField>,
    pub checkboxes: ContributionCheckboxes,
    pub checks: Vec<ContributionCheck>,
    pub commits: ContributionCommits,
    pub links: ContributionLinks,
    pub draft: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionBody {
    pub source: ContributionBodySource,
    #[serde(
        default,
        deserialize_with = "deserialize_contribution_body_path",
        skip_serializing_if = "Option::is_none"
    )]
    pub path: Option<String>,
}

fn deserialize_contribution_body_path<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(Some)
        .ok_or_else(|| serde::de::Error::custom("omit `path` instead of setting it to null"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContributionBodySource {
    UpstreamTemplate,
    File,
    #[default]
    Freeform,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionHumanField {
    pub name: String,
    pub anchor: ContributionAnchor,
    pub obtain: ContributionObtain,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContributionAnchor {
    pub heading: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContributionObtain {
    Operator,
    OperatorConfirmsAgentDraft,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContributionCheckboxes {
    AgentFillsVerified,
    #[default]
    LeaveForOperator,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContributionCheck {
    pub name: String,
    pub command: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionCommits {
    pub shape: ContributionCommitShape,
    pub signoff: bool,
    pub message: ContributionCommitMessage,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_prefix: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributionCommitShape {
    Squash,
    #[default]
    Preserve,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributionCommitMessage {
    #[default]
    Free,
    Conventional,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionLinks {
    pub issue: ContributionIssueLink,
    pub contributor_agreement: ContributorAgreement,
    pub ai_disclosure: ContributionDisclosure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributionIssueLink {
    Required,
    Optional,
    #[default]
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum ContributorAgreement {
    #[default]
    None,
    Agreement(ContributorAgreementNote),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContributorAgreementNote {
    pub kind: ContributorAgreementKind,
    pub note: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ContributorAgreementKind {
    Cla,
    Dco,
}

impl Serialize for ContributorAgreement {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::None => serializer.serialize_str("none"),
            Self::Agreement(note) => note.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ContributorAgreement {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AgreementVisitor;

        impl<'de> serde::de::Visitor<'de> for AgreementVisitor {
            type Value = ContributorAgreement;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("the literal `none` or a contributor agreement mapping")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                if value == "none" {
                    Ok(ContributorAgreement::None)
                } else {
                    Err(E::unknown_variant(value, &["none"]))
                }
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                // Preserve mapping errors rather than hiding unknown keys behind an
                // untagged-enum mismatch.
                ContributorAgreementNote::deserialize(serde::de::value::MapAccessDeserializer::new(
                    map,
                ))
                .map(ContributorAgreement::Agreement)
            }
        }

        deserializer.deserialize_any(AgreementVisitor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionDisclosure {
    pub required: bool,
    pub text: String,
}

impl ContributionSettings {
    fn validate(&self) -> Result<(), String> {
        match (self.body.source, self.body.path.as_deref()) {
            (ContributionBodySource::Freeform, None) => {}
            (ContributionBodySource::Freeform, Some(_)) => {
                return Err("body.path must be omitted for freeform".into());
            }
            (_, None) => return Err("body.path is required for upstream-template and file".into()),
            (_, Some(path)) => {
                validate_repo_relative(path).map_err(|error| format!("body.path: {error}"))?;
                if path.contains(['\\', ':', '*', '?', '"', '<', '>', '|'])
                    || path.chars().any(char::is_control)
                    || path.split('/').any(nonportable_contribution_component)
                {
                    return Err("body.path must be a portable relative file path".into());
                }
            }
        }

        let mut field_names = std::collections::HashSet::new();
        for (index, field) in self.human_fields.iter().enumerate() {
            let name = field.name.trim();
            if name.is_empty() {
                return Err(format!("humanFields[{index}].name must not be blank"));
            }
            if !field_names.insert(name) {
                return Err(format!("humanFields[{index}].name duplicates `{name}`"));
            }
            if field.anchor.heading.trim().is_empty() {
                return Err(format!(
                    "humanFields[{index}].anchor.heading must not be blank"
                ));
            }
        }

        let mut check_names = std::collections::HashSet::new();
        for (index, check) in self.checks.iter().enumerate() {
            let name = check.name.trim();
            if name.is_empty() {
                return Err(format!("checks[{index}].name must not be blank"));
            }
            if !check_names.insert(name) {
                return Err(format!("checks[{index}].name duplicates `{name}`"));
            }
            if check.command.trim().is_empty() {
                return Err(format!("checks[{index}].command must not be blank"));
            }
        }
        Ok(())
    }
}

fn nonportable_contribution_component(component: &str) -> bool {
    if component.is_empty() || component.ends_with(['.', ' ']) {
        return true;
    }
    let stem = component
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || stem
            .strip_prefix("COM")
            .or_else(|| stem.strip_prefix("LPT"))
            .is_some_and(|port| {
                matches!(
                    port,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
}

/// Project settings as stored in YAML file.
/// All fields are optional - missing fields use defaults.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ProjectSettingsFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search: Option<crate::settings::SearchSettings>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_commands: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_commands: Option<Vec<TerminalCommand>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks: Option<HashMap<String, CheckCommand>>,
    /// Declared checks this build cannot run (see [`UnsupportedCheck`]). They
    /// are kept out of `checks`, so nothing plans them and no editor that
    /// replaces `checks` can see them, and [`parse_project_settings`] fills
    /// this rather than serde: a settings save writes them back verbatim.
    #[serde(skip)]
    pub unsupported_checks: BTreeMap<String, UnsupportedCheck>,
    /// Inputs of a dependency-graph NODE that no manifest edge expresses, keyed
    /// by the same `rust:<crate>` / `ts:<package>` token a check's `scope` uses.
    /// Attaching them to the node rather than to a check makes them compose
    /// transitively: the SQL a crate `include_str!`s becomes an input of every
    /// check whose closure reaches that crate. See docs/checks.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_inputs: Option<HashMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<Vec<ProjectReference>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialization: Option<MaterializationSettings>,
    /// The retired tier grid overrides (`tierDefaults`, a legacy global
    /// `activeBackend`, `backends` cells). Read only, as input to the
    /// in-memory conversion into a `models` overlay
    /// ([`convert_project_tiers`]). Cairn never rewrites a project's file to
    /// remove them: a save leaves them where they are.
    #[serde(default, skip_serializing)]
    pub tier_defaults: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing)]
    pub active_backend: Option<String>,
    #[serde(default, skip_serializing)]
    pub backends: Option<HashMap<String, HashMap<String, Preset>>>,
    /// Pools and ladder entries this project adds to or replaces in the
    /// workspace's: pools merge by id, ladder entries by model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<crate::allotment::ModelsOverlay>,
    /// Project-level external MCP servers (overlay workspace set; project wins
    /// on key collision).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_servers: Option<HashMap<String, cairn_packs::server_config::McpServerConfig>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contextual_packages: Option<ContextualPackagesConfig>,
    /// Upstream tool pins whose version bumps may land through the `pinBump`
    /// merge precondition, keyed by tool name. Read from the merge TARGET's
    /// revision, never the PR's, so a bump cannot redefine its own gate. See
    /// docs/checks.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_bumps: Option<BTreeMap<String, PinBumpSpec>>,
    /// Commands an operator may approve by name, keyed by that name. Read
    /// from the default branch's tip, never a branch's, so no branch can
    /// declare the command it asks to have approved. See docs/checks.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_commands: Option<BTreeMap<String, ApprovedCommandSpec>>,
    /// How the store lands work: which registry files merge by structure
    /// rather than by lines. Read from the commit being landed onto, never from
    /// the branch being landed, so no branch can change the rules it lands by.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landing: Option<LandingSettings>,
    /// Preview impact policy, read from the default branch's committed config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previews: Option<PreviewSettings>,
    /// The node scratch: how much of a node's `$TMPDIR` may travel between
    /// machines. See docs/execution-fabric.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scratch: Option<ScratchSettings>,
    /// Machine capabilities every batch, check and session in the project
    /// needs, beyond the toolchains its commands name: a machine that has
    /// measured itself without one is refused by name. Not part of any check's
    /// identity, since it changes where work runs and not what a verdict means.
    /// See docs/checks.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requires: Option<Vec<cairn_common::executor_protocol::ProjectCapability>>,
    /// Wall-time budgets the check cadences are measured against. A budget
    /// is reported beside what was measured and never gates a verdict or
    /// changes a wake. See docs/checks.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_budgets: Option<CheckBudgets>,
    /// How the executor distribution is published: which targets Cairn's
    /// publication actor builds and uploads itself rather than leaving to
    /// GitHub Actions. See docs/releases.md, "Publish as placement".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publish: Option<PublishSettings>,

    /// None means no contribution policy was declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contribution: Option<ContributionSettings>,
    /// When a merged change counts as live, which is when an issue's success
    /// criteria start their clock: `merge` (also the meaning when absent) or
    /// `runnerBoot`. Kept as the raw text: a value this build does not know
    /// (a later build's `releaseTag`) must not make the whole file unreadable,
    /// so it is interpreted only where a criterion freezes, from the revision
    /// being landed onto. See [`LiveAt`] and docs/checks.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_at: Option<String>,
    /// The merge queue's opt-in, the inputs every lane reads, and its runtime
    /// policy. Absent, the queue is unavailable. See docs/checks.md, "Merge
    /// queue".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_queue: Option<cairn_domain::merge_queue::MergeQueueSettings>,
}

/// The values of `liveAt` this build knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveAt {
    Merge,
    RunnerBoot,
}

impl LiveAt {
    pub const VALUES: &'static [&'static str] = &["merge", "runnerBoot"];

    /// The kind a declared `liveAt` names; `Err` carries the value unread.
    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        match raw.map(str::trim) {
            None | Some("merge") => Ok(Self::Merge),
            Some("runnerBoot") => Ok(Self::RunnerBoot),
            Some(other) => Err(other.to_string()),
        }
    }
}

/// The `publish` section of `.cairn/config.yaml`.
///
/// Unknown keys are refused: a misspelled `liveTargets` would otherwise leave
/// every target in shadow while the project believed it had cut one over.
/// The triples are checked against the published targets by the publication
/// actor, which owns that list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PublishSettings {
    /// Targets whose build, upload and verify legs run live on a publisher
    /// executor. Every other target stays a shadow leg, or GitHub's.
    #[serde(default)]
    pub live_targets: Vec<String>,
    /// The desktop release (`desktopRelease` publications): every desktop
    /// target and who builds it. Never read by a merge, which starts executor
    /// publications only. Absent, a desktop release refuses to start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desktop: Option<DesktopPublishSettings>,
}

/// The `publish.desktop` section of `.cairn/config.yaml`. The triples and
/// their builders are checked by the publication actor, which owns the list
/// of desktop targets: every one is required on every release.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DesktopPublishSettings {
    /// Each desktop target and the system that builds and signs it.
    #[serde(default)]
    pub targets: BTreeMap<String, DesktopBuilder>,
    /// The thread a failed, refused, deferred or stalled release leg wakes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<String>,
}

/// Who builds one desktop target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DesktopBuilder {
    /// A `desktopRelease` publisher executor in Cairn's fleet.
    Fleet,
    /// GitHub Actions, uploading to the release's draft, which the actor
    /// polls. Windows only, until its signing credential moves (cairn/7055).
    GithubActions,
}

/// The `checkBudgets` section of `.cairn/config.yaml`.
///
/// Unknown keys are refused, so a misspelled budget is an error rather than a
/// budget the project believes it set. A zero budget is refused too: it would
/// report every wave as over.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CheckBudgets {
    /// A review (turn-end) wave's wall time, in seconds: from the lanes'
    /// submission, after the wave stops deferring to its node's own work, to
    /// the last lane's verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_wave_seconds: Option<std::num::NonZeroU64>,
}

impl CheckBudgets {
    /// The review wave budget in milliseconds, when one is set.
    pub fn review_wave_ms(&self) -> Option<u64> {
        self.review_wave_seconds
            .map(|seconds| seconds.get().saturating_mul(1_000))
    }
}

/// The `scratch` section of `.cairn/config.yaml`.
///
/// Unknown keys are refused: a misspelled `ceilingMB` would otherwise leave the
/// default ceiling in force while the project believed it had raised it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScratchSettings {
    /// Synced, uncompressed bytes a node's scratch may hold, in MiB. A
    /// write-back that would grow the scratch past it is refused by name.
    #[serde(
        default,
        rename = "ceilingMiB",
        skip_serializing_if = "Option::is_none"
    )]
    pub ceiling_mib: Option<u64>,
}

/// The node scratch ceiling when a project sets none: 512 MiB, the object
/// codec's per-pack cap, so any one file that fits a transfer fits the scratch.
pub const DEFAULT_SCRATCH_CEILING_MIB: u64 = 512;

impl ScratchSettings {
    /// The ceiling in bytes, falling back to [`DEFAULT_SCRATCH_CEILING_MIB`].
    pub fn ceiling_bytes(settings: Option<&Self>) -> u64 {
        settings
            .and_then(|settings| settings.ceiling_mib)
            .unwrap_or(DEFAULT_SCRATCH_CEILING_MIB)
            .saturating_mul(1024 * 1024)
    }
}

/// One upstream tool pin a `pinBump` merge may advance.
///
/// The pin file is a JSON object with a string `version` and an optional `skip`
/// array of versions a bump must never select. Unknown keys are refused rather
/// than ignored: a misspelled `frozen` would otherwise silently drop a guard.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PinBumpSpec {
    /// Repo-relative path of the pin file.
    pub pin: String,
    /// Top-level pin fields a bump must leave unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub frozen: Vec<String>,
    /// Configured checks that must have passed, with verified evidence, at the
    /// PR head on every one of `platforms`.
    pub checks: Vec<String>,
    /// The platforms a bump must be proven on, each by its own verdict. Every
    /// one must be in each required check's `verdictPlatforms`, which stays a
    /// trust set: widening a check's trust never adds a platform a bump needs.
    pub platforms: Vec<String>,
}

impl PinBumpSpec {
    /// Every (check, platform) pair a bump of this pin is proven by: each of
    /// `checks` in configuration order, on each of `platforms` sorted and
    /// deduplicated. The `pinBump` merge gate requires a verdict for each pair,
    /// and a review wave on a change to this pin requests a lane for each, so
    /// the two cannot disagree about which verdicts a bump needs.
    pub fn verdict_lanes(&self) -> Vec<(String, String)> {
        let mut platforms = self.platforms.clone();
        platforms.sort();
        platforms.dedup();
        self.checks
            .iter()
            .flat_map(|check| {
                platforms
                    .iter()
                    .map(move |platform| (check.clone(), platform.clone()))
            })
            .collect()
    }
}

/// The most bytes an approved command's `command` may hold.
pub const APPROVED_COMMAND_MAX_BYTES: usize = 16 * 1024;

/// One project-declared command an operator may approve by name
/// (`approvedCommands`): what it is called, what approving it will do, the
/// parameters the approval supplies, and the command those fill in. Read from
/// the default branch's tip, so no branch can declare the command it asks for.
/// Unknown keys are refused: a misspelled `land` would otherwise run the
/// command and land nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandSpec {
    /// What the approval is called where it is asked for.
    pub label: String,
    /// What approving it does, in the operator's terms. May name params as
    /// `{name}`, which the approval shows filled in.
    pub consequence: String,
    /// The values an approval supplies, by placeholder name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, ApprovedCommandParam>,
    /// The shell command, its `{name}` placeholders filled from `params`.
    /// Blank exactly when the declaration names an `action` instead.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub command: String,
    /// Where the command may run: the toolchains it needs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<ApprovedCommandExecutor>,
    /// Seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    /// The one commit the command's changes seal into and land on the
    /// default branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lands: Option<ApprovedCommandLands>,
    /// What follows the landing under the same approval: one element or a
    /// list, each started independently.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub then: Option<ThenList<ApprovedCommandThen>>,
    /// A project action the approval starts directly, in place of a command:
    /// no machine runs anything. Mutually exclusive with `command`, `lands`
    /// and `executor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<ApprovedCommandAction>,
}

/// Where an approved command may run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandExecutor {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_toolchains: Vec<String>,
}

/// One value an approval supplies to its command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum ApprovedCommandParam {
    /// A release version, offered relative to the one `current` reads.
    ReleaseVersion { current: VersionSource },
    /// One of a fixed list of values.
    Choice { values: Vec<String> },
}

/// Where a project's current version is read: a string at a top-level key of
/// a repo-relative JSON file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VersionSource {
    pub path: String,
    pub json_key: String,
}

/// The commit an approved command lands: only changes inside `paths` are
/// sealed, under `message` (which may name params as `{name}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandLands {
    /// Repo-relative globs (`*` stays within a path segment, `**` crosses
    /// them).
    pub paths: Vec<String>,
    pub message: String,
}

/// One thing an approved command chains into once its commit has landed:
/// `rebuild`, or `{publish: {kind, version}}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ThenRepr", into = "ThenRepr")]
pub enum ApprovedCommandThen {
    /// Rebuild and reinstall the desktop app at exactly the landed commit.
    Rebuild,
    /// Start the project's publication of `kind` at exactly the landed commit.
    Publish(ApprovedCommandPublish),
}

/// A project action an approved command names as its whole body:
/// `{publish: {kind, version}}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "PublishEntry", into = "PublishEntry")]
pub enum ApprovedCommandAction {
    /// Start the project's publication of `kind`.
    Publish(ApprovedCommandPublish),
}

/// `{publish: {...}}` as a plain map. serde_yaml reads an externally tagged
/// enum only from a `!publish` tag, and the declaration is written as a map;
/// as JSON this is the same `{"publish":{...}}` an external tag encodes, so
/// the declaration digest is unaffected.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishEntry {
    publish: ApprovedCommandPublish,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum ThenRepr {
    Word(String),
    Publish(PublishEntry),
}

impl TryFrom<ThenRepr> for ApprovedCommandThen {
    type Error = String;
    fn try_from(repr: ThenRepr) -> Result<Self, String> {
        match repr {
            ThenRepr::Word(word) if word == "rebuild" => Ok(Self::Rebuild),
            ThenRepr::Word(word) => Err(format!(
                "`then` names `{word}`; it chains `rebuild` or `{{publish: {{kind, version}}}}`"
            )),
            ThenRepr::Publish(entry) => Ok(Self::Publish(entry.publish)),
        }
    }
}

impl From<ApprovedCommandThen> for ThenRepr {
    fn from(then: ApprovedCommandThen) -> Self {
        match then {
            ApprovedCommandThen::Rebuild => Self::Word("rebuild".into()),
            ApprovedCommandThen::Publish(publish) => Self::Publish(PublishEntry { publish }),
        }
    }
}

impl From<PublishEntry> for ApprovedCommandAction {
    fn from(entry: PublishEntry) -> Self {
        Self::Publish(entry.publish)
    }
}

impl From<ApprovedCommandAction> for PublishEntry {
    fn from(action: ApprovedCommandAction) -> Self {
        match action {
            ApprovedCommandAction::Publish(publish) => Self { publish },
        }
    }
}

/// A publication an approval starts: its kind, and its version as a template
/// over the declared params (`"{version}"`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApprovedCommandPublish {
    pub kind: String,
    pub version: String,
    /// `rehearsal: true` starts the release in shadow mode: every leg runs on
    /// the publishers and nothing public is touched. Omitted when false, so a
    /// declaration without it keeps the digest it always had.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rehearsal: bool,
    /// `channel: dev` publishes the approved main snapshot to the desktop dev
    /// channel at its dev version (`publications::dev_version`), never the
    /// public latest release. Only an `action` takes it, with `version: main`.
    /// Omitted for stable, so a declaration without it keeps its digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

/// The channels a desktop release publishes on; absent means `stable`.
pub const PUBLISH_CHANNELS: &[&str] = &["stable", "dev"];

/// The publication kinds an approval may start. A desktop release is the only
/// one a person must approve; executor and tool-pin publications start from
/// merges and the publish action.
pub const APPROVED_PUBLISH_KINDS: &[&str] = &["desktopRelease"];

/// The `version` a rehearsal `action` declares to rehearse the approved main
/// snapshot: the act's `defined_by_commit`, at the version that commit's
/// `package.json` names. A live release and a `then` element always name an
/// X.Y.Z, which selects its tag or accepted bump.
pub const REHEARSE_MAIN: &str = "main";

pub use cairn_common::requests::ThenList;

impl ApprovedCommandSpec {
    /// The names inside `{...}` in `text`, in order of first appearance and
    /// deduplicated. A `{` with no closing `}` ends the scan; validation
    /// refuses it.
    pub fn placeholders(text: &str) -> Vec<String> {
        scan_placeholders(text).0
    }

    fn validate(&self) -> Result<(), String> {
        if self.label.trim().is_empty() {
            return Err("`label` is blank".into());
        }
        if self.consequence.trim().is_empty() {
            return Err("`consequence` is blank".into());
        }
        for (name, param) in &self.params {
            if !is_param_name(name) {
                return Err(format!(
                    "param `{name}` is not a name like `version` (a lowercase letter, then letters, digits or `_`)"
                ));
            }
            param
                .validate()
                .map_err(|error| format!("params.{name}: {error}"))?;
        }
        if let Some(ApprovedCommandAction::Publish(publish)) = &self.action {
            let present: Vec<&str> = [
                (!self.command.is_empty(), "`command`"),
                (self.lands.is_some(), "`lands`"),
                (self.executor.is_some(), "`executor`"),
            ]
            .into_iter()
            .filter_map(|(present, key)| present.then_some(key))
            .collect();
            if !present.is_empty() {
                return Err(format!(
                    "`action` runs no command on a machine, so it takes no {}",
                    present.join(", ")
                ));
            }
            self.check_publish("action.publish", publish, true)?;
            self.check_placeholders("consequence", &self.consequence)?;
            if self.then.is_some() {
                return Err(
                    "`then` follows a landing, and this command declares no `lands`".into(),
                );
            }
            return Ok(());
        }
        if self.command.trim().is_empty() {
            return Err("`command` is blank; declare a `command` or an `action`".into());
        }
        if self.command.len() > APPROVED_COMMAND_MAX_BYTES {
            return Err(format!(
                "`command` is {} bytes, over the {APPROVED_COMMAND_MAX_BYTES}-byte limit",
                self.command.len()
            ));
        }
        if self.command.contains('\0') {
            return Err("`command` contains a NUL byte".into());
        }
        self.check_placeholders("command", &self.command)?;
        self.check_placeholders("consequence", &self.consequence)?;
        if let Some(timeout) = self.timeout {
            let ceiling = u64::from(cairn_common::run_contract::RUN_BATCH_CEILING_MS);
            if timeout == 0 {
                return Err("`timeout` is a positive number of seconds".into());
            }
            if timeout.checked_mul(1_000).is_none_or(|ms| ms > ceiling) {
                return Err(format!(
                    "`timeout` of {timeout} s is past the {} s batch ceiling",
                    ceiling / 1_000
                ));
            }
        }
        if let Some(lands) = &self.lands {
            if lands.paths.is_empty() {
                return Err("`lands.paths` names no paths".into());
            }
            for path in &lands.paths {
                validate_repo_glob(path).map_err(|error| format!("lands.paths: {error}"))?;
            }
            if lands.message.trim().is_empty() {
                return Err("`lands.message` is blank".into());
            }
            self.check_placeholders("lands.message", &lands.message)?;
        } else if self.then.is_some() {
            return Err("`then` follows a landing, and this command declares no `lands`".into());
        }
        if let Some(then) = &self.then {
            if then.0.is_empty() {
                return Err("`then` is an empty list; omit it to chain nothing".into());
            }
            let mut rebuilds = 0;
            let mut kinds: Vec<&str> = Vec::new();
            for (index, next) in then.0.iter().enumerate() {
                match next {
                    ApprovedCommandThen::Rebuild => rebuilds += 1,
                    ApprovedCommandThen::Publish(publish) => {
                        self.check_publish(&format!("then[{index}].publish"), publish, false)?;
                        if kinds.contains(&publish.kind.as_str()) {
                            return Err(format!("`then` publishes {} twice", publish.kind));
                        }
                        kinds.push(&publish.kind);
                    }
                }
            }
            if rebuilds > 1 {
                return Err("`then` names `rebuild` twice".into());
            }
        }
        Ok(())
    }

    /// A publication the approval starts: a kind an approval may start, and a
    /// version template over declared params, or [`REHEARSE_MAIN`] on a
    /// rehearsal `action`.
    fn check_publish(
        &self,
        field: &str,
        publish: &ApprovedCommandPublish,
        is_action: bool,
    ) -> Result<(), String> {
        if !APPROVED_PUBLISH_KINDS.contains(&publish.kind.as_str()) {
            return Err(format!(
                "`{field}.kind` must be {}, not `{}`",
                APPROVED_PUBLISH_KINDS.join(" or "),
                publish.kind
            ));
        }
        if publish.version.trim().is_empty() {
            return Err(format!("`{field}.version` is blank"));
        }
        if let Some(channel) = publish.channel.as_deref() {
            if !PUBLISH_CHANNELS.contains(&channel) {
                return Err(format!(
                    "`{field}.channel` must be {}, not `{channel}`",
                    PUBLISH_CHANNELS.join(" or ")
                ));
            }
            if channel == "dev" {
                if !is_action {
                    return Err(format!(
                        "`{field}.channel` is `dev`, which only an `action` takes: a dev release publishes the approved main snapshot, not a commit a `then` landed"
                    ));
                }
                if publish.version != REHEARSE_MAIN {
                    return Err(format!(
                        "`{field}.channel` is `dev`, so `{field}.version` must be `{REHEARSE_MAIN}`: a dev release's version is derived from the snapshot, never declared"
                    ));
                }
                return Ok(());
            }
        }
        if publish.version == REHEARSE_MAIN {
            if !is_action {
                return Err(format!(
                    "`{field}.version` is `{REHEARSE_MAIN}`, which only a rehearsal `action` takes; a `then` publishes the commit it landed, so it names X.Y.Z"
                ));
            }
            if !publish.rehearsal {
                return Err(format!(
                    "`{field}.version` is `{REHEARSE_MAIN}`, which rehearses the approved main snapshot and so requires `rehearsal: true`; a release names X.Y.Z"
                ));
            }
            return Ok(());
        }
        self.check_placeholders(&format!("{field}.version"), &publish.version)
    }

    /// Every placeholder in `text` is closed and names a declared param.
    fn check_placeholders(&self, field: &str, text: &str) -> Result<(), String> {
        let (names, unclosed) = scan_placeholders(text);
        if let Some(error) = unclosed {
            return Err(format!("`{field}`: {error}"));
        }
        for name in names {
            if !self.params.contains_key(&name) {
                return Err(format!(
                    "`{field}` names `{{{name}}}`, which is not a declared param"
                ));
            }
        }
        Ok(())
    }
}

impl ApprovedCommandParam {
    fn validate(&self) -> Result<(), String> {
        match self {
            Self::ReleaseVersion { current } => {
                validate_repo_relative(&current.path)
                    .map_err(|error| format!("current.path: {error}"))?;
                if current.json_key.trim().is_empty() {
                    return Err("`current.jsonKey` is blank".into());
                }
                Ok(())
            }
            Self::Choice { values } => {
                if values.is_empty() {
                    return Err("a `choice` offers at least one value".into());
                }
                for value in values {
                    let plain = !value.is_empty()
                        && value
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
                    if !plain {
                        return Err(format!(
                            "choice value `{value}` is not made of letters, digits, `.`, `_` and `-`"
                        ));
                    }
                }
                Ok(())
            }
        }
    }
}

/// The `{...}` names in `text` (in order, deduplicated), and the refusal for
/// a `{` left unclosed, which ends the scan.
fn scan_placeholders(text: &str) -> (Vec<String>, Option<String>) {
    let mut names: Vec<String> = Vec::new();
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            return (
                names,
                Some(format!(
                    "`{}` opens a placeholder it never closes",
                    &rest[open..]
                )),
            );
        };
        let name = &after[..close];
        if !names.iter().any(|seen| seen == name) {
            names.push(name.to_string());
        }
        rest = &after[close + 1..];
    }
    (names, None)
}

/// `^[a-z][a-z0-9-]*$`
fn is_approved_command_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// `^[a-z][a-zA-Z0-9_]*$`
fn is_param_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// A nonblank path inside the repository: not absolute, no `..` component.
fn validate_repo_relative(path: &str) -> Result<(), String> {
    if path.trim().is_empty() {
        return Err("a path is blank".into());
    }
    if path.contains('\0') {
        return Err(format!("`{path}` contains a NUL byte"));
    }
    let drive = path.as_bytes().get(1) == Some(&b':');
    if path.starts_with('/') || path.starts_with('\\') || drive {
        return Err(format!("`{path}` is absolute; paths are repo-relative"));
    }
    if path.split(['/', '\\']).any(|component| component == "..") {
        return Err(format!("`{path}` climbs out of the repository with `..`"));
    }
    Ok(())
}

/// A repo-relative glob whose `[...]` classes and `{...}` alternations close.
fn validate_repo_glob(glob: &str) -> Result<(), String> {
    validate_repo_relative(glob)?;
    let mut in_class = false;
    let mut alternation_depth = 0usize;
    for c in glob.chars() {
        match c {
            ']' if in_class => in_class = false,
            _ if in_class => {}
            '[' => in_class = true,
            '{' => alternation_depth += 1,
            '}' if alternation_depth == 0 => {
                return Err(format!("`{glob}` closes a `{{` it never opened"));
            }
            '}' => alternation_depth -= 1,
            _ => {}
        }
    }
    if in_class || alternation_depth > 0 {
        return Err(format!("`{glob}` leaves a `[` or `{{` unclosed"));
    }
    Ok(())
}

/// What the deserializer cannot say about `approvedCommands`: each name, and
/// each declaration's fields taken together. The first refusal names the
/// command it belongs to, and fails the whole file.
pub fn validate_approved_commands(
    map: &BTreeMap<String, ApprovedCommandSpec>,
) -> Result<(), String> {
    for (name, spec) in map {
        if !is_approved_command_name(name) {
            return Err(format!(
                "approvedCommands.{name}: `{name}` is not a name like `bump` (a lowercase letter, then lowercase letters, digits or `-`)"
            ));
        }
        spec.validate()
            .map_err(|error| format!("approvedCommands.{name}: {error}"))?;
    }
    Ok(())
}

/// The `landing` section of `.cairn/config.yaml`.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingSettings {
    /// Sequential identifiers a branch authors provisionally and the store
    /// binds when the branch lands on the default branch, by name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub identifiers: BTreeMap<String, LandingIdentifier>,
    /// Paths whose conflicts the store settles structurally, first match wins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merge: Vec<LandingMergeRule>,
    /// Committed outputs a command derives from sources. A replay whose every
    /// conflict falls inside these globs lands taking the branch's bytes, marks
    /// them stale, and regenerates them in a placed batch; first match wins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub regenerate: Vec<LandingRegenerateRule>,
}

/// One declared regenerable output (`landing.regenerate`): the globs it covers,
/// the command that rewrites them from the branch's sources, and the command
/// that proves the result fresh. Every field but the placement and timeout is
/// required, and a rule missing one fails the whole file: a rule that quietly
/// dropped out would turn a conflict into a stale landing nobody regenerates.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingRegenerateRule {
    /// Repo-relative globs (`*` stays within a path segment, `**` crosses
    /// them).
    pub paths: Vec<String>,
    /// Rewrites the covered paths in the branch's checkout.
    pub regenerate: String,
    /// Exits zero only when the covered paths are fresh for the checkout.
    pub check: String,
    /// Where the regeneration may run: the toolchains it needs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<cairn_common::executor_protocol::ExecutorSelector>,
    /// Seconds each of the two commands may run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u32>,
    /// The project check whose pass at a head proves these outputs fresh
    /// there. Only it clears a failed regeneration: a check whose `impact`
    /// merely includes the paths reads them as inputs and proves nothing about
    /// them. Without one, only a regeneration that succeeds clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
}

impl LandingRegenerateRule {
    /// What the deserializer cannot say: a rule covers something and names
    /// both of its commands.
    fn validate(&self) -> Result<(), String> {
        if self.paths.iter().all(|path| path.trim().is_empty()) {
            return Err("a regenerate rule names the `paths` it covers".into());
        }
        if self.regenerate.trim().is_empty() {
            return Err("a regenerate rule names its `regenerate` command".into());
        }
        if self.check.trim().is_empty() {
            return Err("a regenerate rule names its `check` command".into());
        }
        if self.timeout == Some(0) {
            return Err("a regenerate rule's `timeout` is a positive number of seconds".into());
        }
        Ok(())
    }

    /// A rule's batch is placed only on a platform its proving lane's verdict
    /// counts on, so an `executor.os` outside the lane's declared
    /// `verdictPlatforms` names a machine it could never run on. The lane is
    /// the one source of the platforms; a lane that declares none counts the
    /// runner's own platform, which only the runner knows.
    fn validate_placement(
        &self,
        checks: Option<&HashMap<String, CheckCommand>>,
    ) -> Result<(), String> {
        let (Some(lane), Some(os)) = (
            self.lane.as_deref(),
            self.executor
                .as_ref()
                .and_then(|selector| selector.os.as_deref()),
        ) else {
            return Ok(());
        };
        let Some(platforms) = checks
            .and_then(|checks| checks.get(lane))
            .and_then(|check| check.verdict_platforms.as_ref())
        else {
            return Ok(());
        };
        if platforms
            .iter()
            .any(|platform| platform.eq_ignore_ascii_case(os))
        {
            return Ok(());
        }
        Err(format!(
            "`executor.os: {os}` is outside `verdictPlatforms` [{}] of its proving lane `{lane}`; \
             a regeneration is placed only where that lane's verdict counts",
            platforms.join(", ")
        ))
    }
}

/// One declared sequential identifier: a binding rule and where it applies.
/// The rules are code; this instantiates one. Fields are kept as written so a
/// kind this build does not know survives a settings round trip;
/// [`LandingIdentifier::rule`] is the typed reading.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingIdentifier {
    pub kind: String,
    /// `numbered-file`: the repo-relative directory of `NNNN_name.ext` files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory: Option<String>,
    /// `numbered-file`: digits in a bound number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub width: Option<usize>,
    /// `version-heading`: the repo-relative file declaring the constant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// `version-heading`: the constant whose doc block holds the headings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
}

/// The binding rules the landing knows how to apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IdentifierRule {
    /// Files named `NNNN_name.ext` (or provisionally `NEXT_name.ext`) in one
    /// directory: every file a branch adds takes the destination's next free
    /// numbers, its stem rewritten wherever the branch names it.
    NumberedFile { directory: String, width: usize },
    /// `/// Version N` headings above a constant: the one heading a branch
    /// authors takes the destination's version plus one.
    VersionHeading { file: String, anchor: String },
}

impl LandingIdentifier {
    /// The rule this declaration instantiates: `Ok(None)` for a kind this
    /// build does not know, an error for a known kind missing what it needs.
    pub fn rule(&self) -> Result<Option<IdentifierRule>, String> {
        match self.kind.as_str() {
            "numbered-file" => match (&self.directory, self.width) {
                (Some(directory), width) => Ok(Some(IdentifierRule::NumberedFile {
                    directory: directory.trim_end_matches('/').to_string(),
                    width: width.unwrap_or(4),
                })),
                (None, _) => Err("a `numbered-file` identifier names its `directory`".into()),
            },
            "version-heading" => match (&self.file, &self.anchor) {
                (Some(file), Some(anchor)) => Ok(Some(IdentifierRule::VersionHeading {
                    file: file.clone(),
                    anchor: anchor.clone(),
                })),
                _ => Err("a `version-heading` identifier names its `file` and `anchor`".into()),
            },
            _ => Ok(None),
        }
    }
}

/// One declared structural merge: a merge kind and the path globs it covers.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LandingMergeRule {
    /// Repo-relative globs (`*` stays within a path segment, `**` crosses
    /// them).
    pub paths: Vec<String>,
    /// The merge kind's wire name. Kept as written so a kind this build does
    /// not know survives a settings round trip; [`LandingMergeRule::merge_kind`]
    /// is the typed reading.
    pub kind: String,
    /// `version-paragraphs`: the constant whose doc block is merged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
}

/// The structural merges the store knows how to perform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LandingMergeKind {
    /// The elements of a list merge as a set in base order: both sides'
    /// insertions are kept, an identical insertion once.
    OrderedSet,
    /// The paragraphs of one constant's doc block merge as an ordered set,
    /// the same way: two branches each adding a `/// Version` paragraph keep
    /// both, the landed side's first.
    VersionParagraphs,
}

impl LandingMergeRule {
    /// The kind this build can perform, or `None` for one it does not know,
    /// whose paths keep the line merge.
    pub fn merge_kind(&self) -> Option<LandingMergeKind> {
        match self.kind.as_str() {
            "ordered-set" => Some(LandingMergeKind::OrderedSet),
            "version-paragraphs" => Some(LandingMergeKind::VersionParagraphs),
            _ => None,
        }
    }
}

impl ProjectSettingsFile {
    /// These settings without any key that makes Cairn run a command: what an
    /// untrusted project has in force. Trust covers the whole in-repo
    /// `.cairn/`, but only these keys are cleared rather than the whole file,
    /// because the rest (the default branch above all, which fixes the base a
    /// project's branches are cut from) must not change when trust is granted.
    pub fn without_commands(mut self) -> Self {
        self.setup_commands = None;
        self.terminal_commands = None;
        self.checks = None;
        self.unsupported_checks.clear();
        self.pin_bumps = None;
        self.approved_commands = None;
        self.mcp_servers = None;
        if let Some(landing) = self.landing.as_mut() {
            landing.regenerate.clear();
        }
        self
    }

    /// The legacy global default provider this project config still carries, if any.
    pub fn legacy_active_backend(&self) -> Option<&str> {
        self.active_backend.as_deref()
    }

    /// Get the populate config for executor materializations.
    /// Returns the configured PopulateConfig, or empty (skip-all) by default.
    pub fn populate_config(&self) -> PopulateConfig {
        self.materialization
            .as_ref()
            .map(|w| w.populate.clone())
            .unwrap_or_default()
    }
}

/// Intermediate struct for loading legacy config files.
/// Used to detect removed fields (ciCommands, persistent) for migration.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyProjectSettingsFile {
    #[serde(default)]
    search: Option<crate::settings::SearchSettings>,
    #[serde(default)]
    ci_commands: Option<Vec<String>>,
    #[serde(default)]
    setup_commands: Option<Vec<String>>,
    #[serde(default)]
    copy_files: Option<Vec<String>>,
    #[serde(default)]
    terminal_commands: Option<Vec<LegacyTerminalCommand>>,
    /// Read entry by entry under the build's vocabulary, so one value this
    /// build does not know costs only the check that carries it.
    #[serde(default)]
    checks: Option<BTreeMap<String, serde_yaml::Value>>,
    #[serde(default)]
    extra_inputs: Option<HashMap<String, Vec<String>>>,
    #[serde(default)]
    default_branch: Option<String>,
    #[serde(default)]
    references: Option<Vec<ProjectReference>>,
    #[serde(default)]
    materialization: Option<MaterializationSettings>,
    // Preset fields — must be present so they survive the legacy parse path
    #[serde(default)]
    tier_defaults: Option<HashMap<String, String>>,
    #[serde(default)]
    active_backend: Option<String>,
    #[serde(default)]
    backends: Option<HashMap<String, HashMap<String, Preset>>>,
    #[serde(default)]
    models: Option<crate::allotment::ModelsOverlay>,
    #[serde(default)]
    mcp_servers: Option<HashMap<String, cairn_packs::server_config::McpServerConfig>>,
    #[serde(default)]
    contextual_packages: Option<ContextualPackagesConfig>,
    #[serde(default)]
    landing: Option<LandingSettings>,
    #[serde(default)]
    previews: Option<PreviewSettings>,
    #[serde(default)]
    pin_bumps: Option<BTreeMap<String, PinBumpSpec>>,
    #[serde(default)]
    approved_commands: Option<BTreeMap<String, ApprovedCommandSpec>>,
    #[serde(default)]
    scratch: Option<ScratchSettings>,
    #[serde(default)]
    requires: Option<Vec<cairn_common::executor_protocol::ProjectCapability>>,
    #[serde(default)]
    check_budgets: Option<CheckBudgets>,
    #[serde(default)]
    publish: Option<PublishSettings>,
    #[serde(default)]
    contribution: Option<ContributionSettings>,
    /// Any YAML value: one this build cannot read as text is kept as its
    /// rendering, so the criterion that reads it can say what it found.
    #[serde(default)]
    live_at: Option<serde_yaml::Value>,
    #[serde(default)]
    merge_queue: Option<cairn_domain::merge_queue::MergeQueueSettings>,
}

/// Legacy terminal command with persistent field
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyTerminalCommand {
    name: String,
    command: String,
    #[serde(default)]
    persistent: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectConfigMigration {
    Current,
    Legacy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectConfigError {
    Missing {
        path: PathBuf,
    },
    Read {
        path: PathBuf,
        source: String,
    },
    InvalidUtf8 {
        path: PathBuf,
        source: String,
    },
    Parse {
        path: PathBuf,
        source: String,
    },
    InvalidRoot {
        path: PathBuf,
    },
    Mutation {
        path: PathBuf,
        source: String,
    },
    Render {
        path: PathBuf,
        source: String,
    },
    DestructiveChange {
        path: PathBuf,
        before_lines: usize,
        after_lines: usize,
        before_bytes: usize,
        after_bytes: usize,
    },
    Persist {
        path: PathBuf,
        source: String,
    },
}

impl fmt::Display for ProjectConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing { path } => write!(f, "project config is missing at {}", path.display()),
            Self::Read { path, source } => write!(f, "failed to read project config at {}: {source}", path.display()),
            Self::InvalidUtf8 { path, source } => write!(f, "project config at {} is not valid UTF-8: {source}", path.display()),
            Self::Parse { path, source } => write!(f, "failed to parse project config at {}: {source}", path.display()),
            Self::InvalidRoot { path } => write!(f, "project config root at {} must be a YAML mapping", path.display()),
            Self::Mutation { path, source } => write!(f, "project config mutation failed at {}: {source}", path.display()),
            Self::Render { path, source } => write!(f, "failed to render project config at {}: {source}", path.display()),
            Self::DestructiveChange { path, before_lines, after_lines, before_bytes, after_bytes } => write!(f, "refusing destructive project config rewrite at {} (non-comment lines {before_lines} -> {after_lines}, bytes {before_bytes} -> {after_bytes})", path.display()),
            Self::Persist { path, source } => write!(f, "failed to persist project config at {}: {source}", path.display()),
        }
    }
}

impl std::error::Error for ProjectConfigError {}

/// Where `source`'s config file lives on disk: the checkout's live file, or the
/// immutable published view of a Workspace commit, whose path changes with
/// every commit. For diagnostics and change detection; bytes are read through
/// [`crate::project_source::resolve`].
pub fn source_config_path(source: &ProjectConfigSource<'_>) -> PathBuf {
    match source {
        ProjectConfigSource::InTree { checkout } => {
            crate::project_source::live_config_path(checkout)
        }
        ProjectConfigSource::Workspace { snapshot } => {
            snapshot.definitions_root().join("config.yaml")
        }
    }
}

/// Strictly load the project configuration without writing or migrating it.
pub fn load_project_settings_strict(
    source: &ProjectConfigSource<'_>,
) -> Result<(ProjectSettingsFile, ProjectConfigMigration), ProjectConfigError> {
    let path = source_config_path(source);
    let bytes = crate::project_source::resolve(source, crate::project_source::Revision::Live)
        .map_err(|error| ProjectConfigError::Read {
            path: path.clone(),
            source: error.to_string(),
        })?
        .bytes
        .ok_or_else(|| ProjectConfigError::Missing { path: path.clone() })?;
    parse_project_settings_bytes(&path, &bytes)
}

/// Tolerant, read-only projection. Missing or invalid configuration becomes the
/// default, but is never migrated or otherwise written as a side effect.
pub fn load_project_settings_read_only(source: &ProjectConfigSource<'_>) -> ProjectSettingsFile {
    match load_project_settings_strict(source) {
        Ok((file, _)) => file,
        Err(ProjectConfigError::Missing { .. }) => ProjectSettingsFile::default(),
        Err(e) => {
            log::error!("Using default read-only project settings: {e}");
            ProjectSettingsFile::default()
        }
    }
}

/// The checkout whose missing operator trust keeps what `source` declares to
/// run out of force, or `None` when its commands are in force.
///
/// An InTree source is asked of the checkout it names, which must be the
/// project's primary checkout: trust is recorded for that path, never for a
/// worktree. A Workspace source is trusted by construction: its store holds
/// only what authenticated principals committed, and no file planted in the
/// checkout is ever read through it.
pub fn untrusted_checkout<'a>(source: &ProjectConfigSource<'a>) -> Option<&'a Path> {
    match source {
        ProjectConfigSource::InTree { checkout }
            if !crate::library::trust::is_trusted(checkout) =>
        {
            Some(checkout)
        }
        _ => None,
    }
}

/// The project's settings as they are in force for `source`:
/// [`load_project_settings_read_only`], with every key that makes Cairn run a
/// command cleared when an InTree project is untrusted
/// ([`ProjectSettingsFile::without_commands`], [`untrusted_checkout`]). A
/// caller that acts on the settings reads here; one that shows or edits the
/// file reads it whole.
pub fn load_project_settings_in_force(source: &ProjectConfigSource<'_>) -> ProjectSettingsFile {
    let file = load_project_settings_read_only(source);
    if untrusted_checkout(source).is_some() {
        file.without_commands()
    } else {
        file
    }
}

/// Resolve the effective default branch for a project.
///
/// Precedence: an explicit `defaultBranch` in the project's `.cairn/config.yaml`
/// wins, then the value stored on the project row, then the hard fallback
/// `"main"`. Both the UI projection and branch-coordinate creation resolve
/// through this helper so they always agree on the durable base.
pub fn resolve_default_branch(
    config: &ProjectSettingsFile,
    stored_default_branch: Option<&str>,
) -> String {
    config
        .default_branch
        .clone()
        .or_else(|| stored_default_branch.map(str::to_string))
        .unwrap_or_else(|| "main".to_string())
}

/// The effective default branch of a project whose checkout is at
/// `project_path` (absent for a project with no local checkout) and whose row
/// stores `stored_default_branch`: [`resolve_default_branch`] over the
/// checkout's read-only settings. Every reader that needs the effective default
/// resolves it here, so the config's precedence over the stored column is
/// decided in one place.
pub fn effective_default_branch(
    source: Option<&ProjectConfigSource<'_>>,
    stored_default_branch: Option<&str>,
) -> String {
    let config = source
        .map(load_project_settings_read_only)
        .unwrap_or_default();
    resolve_default_branch(&config, stored_default_branch)
}

/// Load the raw project settings file.
/// Returns (settings, needs_migration) where needs_migration is true if legacy fields were found.
fn load_project_settings_file(
    source: &ProjectConfigSource<'_>,
) -> Result<(ProjectSettingsFile, bool), String> {
    match load_project_settings_strict(source) {
        Ok((settings, migration)) => Ok((settings, migration == ProjectConfigMigration::Legacy)),
        Err(ProjectConfigError::Missing { .. }) => Ok((ProjectSettingsFile::default(), false)),
        Err(error) => Err(error.to_string()),
    }
}

/// The config document's YAML root, after the checks every reader shares:
/// UTF-8, well-formed YAML, and a mapping (or the comment-only null root).
fn parse_project_config_root<'a>(
    path: &Path,
    bytes: &'a [u8],
) -> Result<(&'a str, serde_yaml::Value), ProjectConfigError> {
    let content = std::str::from_utf8(bytes).map_err(|error| ProjectConfigError::InvalidUtf8 {
        path: path.to_path_buf(),
        source: error.to_string(),
    })?;
    let root = serde_yaml::from_str::<serde_yaml::Value>(content).map_err(|error| {
        ProjectConfigError::Parse {
            path: path.to_path_buf(),
            source: error.to_string(),
        }
    })?;
    // A null root is the file Cairn itself generates: the default template is
    // comment-only, which YAML parses as null. Only a genuinely wrong root
    // (sequence, scalar) is invalid.
    if !matches!(
        root,
        serde_yaml::Value::Mapping(_) | serde_yaml::Value::Null
    ) {
        return Err(ProjectConfigError::InvalidRoot {
            path: path.to_path_buf(),
        });
    }
    Ok((content, root))
}

fn parse_project_settings_bytes(
    path: &Path,
    bytes: &[u8],
) -> Result<(ProjectSettingsFile, ProjectConfigMigration), ProjectConfigError> {
    let (content, _root) = parse_project_config_root(path, bytes)?;
    let (settings, legacy) =
        parse_project_settings(content).map_err(|source| ProjectConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
    Ok((
        settings,
        if legacy {
            ProjectConfigMigration::Legacy
        } else {
            ProjectConfigMigration::Current
        },
    ))
}

/// Parse `.cairn/config.yaml` CONTENT into settings, independent of where those
/// bytes came from. The filesystem loader reads a checkout; the check cadences
/// read the same file out of the immutable commit they are evaluating. Both go
/// through this one parser so a commit-sourced contract and a checkout-sourced
/// contract can never diverge in how they interpret the same bytes.
///
/// Returns (settings, needs_migration) where needs_migration is true if legacy
/// fields were found. A commit-sourced caller ignores the migration flag: a
/// sealed commit is not something to rewrite.
pub fn parse_project_settings(content: &str) -> Result<(ProjectSettingsFile, bool), String> {
    let parsed = parse_project_settings_under(content, &CheckVocabulary::this_build())?;
    note_unsupported_checks(&parsed.0.unsupported_checks);
    Ok(parsed)
}

/// [`parse_project_settings`] under an explicit check vocabulary, which is how
/// a test stands in for a build older than the config it reads. Logs nothing:
/// a caller judging a file the project does not run yet, such as a merge's
/// preflight, must not report its checks as skipped.
fn parse_project_settings_under(
    content: &str,
    vocabulary: &CheckVocabulary,
) -> Result<(ProjectSettingsFile, bool), String> {
    // First try to parse as legacy format to detect deprecated fields
    let legacy: LegacyProjectSettingsFile = serde_yaml::from_str(content)
        .map_err(|e| format!("Failed to parse project config file: {}", e))?;

    // Check if migration is needed
    let has_ci_commands = legacy.ci_commands.is_some();
    let has_copy_files = legacy.copy_files.is_some();
    if let Some(ref files) = legacy.copy_files {
        log::warn!(
            "Removing deprecated copyFiles from project config: {:?}. \
             Use materialization.populate.copy patterns instead.",
            files
        );
    }
    let has_persistent = legacy
        .terminal_commands
        .as_ref()
        .map(|cmds| cmds.iter().any(|c| c.persistent))
        .unwrap_or(false);
    // Legacy seedIgnored field triggers migration to clear it from the file
    let has_legacy_seed_ignored = legacy
        .materialization
        .as_ref()
        .and_then(|w| w.seed_ignored)
        .is_some();
    let needs_migration =
        has_ci_commands || has_copy_files || has_persistent || has_legacy_seed_ignored;

    let mut checks = None;
    let mut unsupported_checks = BTreeMap::new();
    if let Some(declared) = legacy.checks {
        let mut supported = HashMap::with_capacity(declared.len());
        for (name, entry) in declared {
            let refused = |error: &dyn std::fmt::Display| {
                format!("Failed to parse project config file: checks.{name}: {error}")
            };
            match read_declared_check(entry, vocabulary) {
                Ok(DeclaredCheck::Supported(check)) => {
                    validate_check_cadence(&check).map_err(|error| refused(&error))?;
                    validate_check_merge_queue(&check).map_err(|error| refused(&error))?;
                    supported.insert(name, *check);
                }
                Ok(DeclaredCheck::Unsupported(unsupported)) => {
                    unsupported_checks.insert(name, unsupported);
                }
                Err(error) => return Err(refused(&error)),
            }
        }
        checks = Some(supported);
    }

    // Convert to current format (dropping deprecated fields)
    let mut settings = ProjectSettingsFile {
        search: legacy.search,
        setup_commands: legacy.setup_commands,
        terminal_commands: legacy.terminal_commands.map(|cmds| {
            cmds.into_iter()
                .map(|c| TerminalCommand {
                    name: c.name,
                    command: c.command,
                })
                .collect()
        }),
        checks,
        unsupported_checks,
        extra_inputs: legacy.extra_inputs,
        default_branch: legacy.default_branch,
        references: legacy.references,
        materialization: legacy.materialization,
        tier_defaults: legacy.tier_defaults,
        active_backend: legacy.active_backend,
        backends: legacy.backends,
        models: legacy.models,
        mcp_servers: legacy.mcp_servers,
        contextual_packages: legacy.contextual_packages,
        landing: legacy.landing,
        previews: legacy.previews,
        pin_bumps: legacy.pin_bumps,
        approved_commands: legacy.approved_commands,
        scratch: legacy.scratch,
        requires: legacy.requires,
        check_budgets: legacy.check_budgets,
        publish: legacy.publish,
        contribution: legacy.contribution,
        live_at: legacy.live_at.map(|value| match value {
            serde_yaml::Value::String(text) => text,
            other => serde_yaml::to_string(&other)
                .map(|text| text.trim().to_string())
                .unwrap_or_else(|_| format!("{other:?}")),
        }),
        merge_queue: legacy.merge_queue,
    };

    if let Some(previews) = &settings.previews {
        previews.required.validate()?;
    }
    if let Some(policy) = &mut settings.contextual_packages {
        policy.normalize()?;
    }
    if let Some(landing) = &settings.landing {
        for (index, rule) in landing.regenerate.iter().enumerate() {
            rule.validate()
                .and_then(|()| rule.validate_placement(settings.checks.as_ref()))
                .map_err(|error| {
                    format!(
                        "Failed to parse project config file: landing.regenerate[{index}]: {error}"
                    )
                })?;
        }
    }
    if let Some(commands) = &settings.approved_commands {
        validate_approved_commands(commands)
            .map_err(|error| format!("Failed to parse project config file: {error}"))?;
    }
    if let Some(queue) = &settings.merge_queue {
        validate_merge_queue(queue)
            .map_err(|error| format!("Failed to parse project config file: mergeQueue.{error}"))?;
    }

    if let Some(contribution) = &settings.contribution {
        contribution.validate().map_err(|error| {
            format!("Failed to parse project config file: contribution.{error}")
        })?;
    }

    Ok((settings, needs_migration))
}

const MAIN_ONLY_UNRUN: &str = "`when: main` needs a `mainCadence` block: no branch wave \
     runs a main-only check, so without one nothing would ever run it";
const MAIN_ONLY_GATE: &str = "`policy: gate` cannot be `when: main`: a gate bites only \
     through a verdict on the exact branch tip, and a main-only check never produces one";

const HANDOFF_GATE: &str = "`policy: gate` cannot be `when: handoff`: a handoff check \
     has no verdict at the branch tip until the PR artifact is written, so a gate would \
     bite on nothing before handoff";

const MAIN_IMPACT_UNRUN: &str = "`mainImpact` needs a `mainCadence` block: its globs start \
     only the main cadence, so without one nothing would ever run on them";
const MAIN_IMPACT_UNKEYED: &str = "`mainImpact` needs `impact` or `scope`: a check that \
     declares neither already keys on, and starts for, the whole tree";

/// The cadence rules the deserializer cannot express, because each relates two
/// fields of one check.
fn validate_check_cadence(check: &CheckCommand) -> Result<(), String> {
    if check.when == CheckWhen::Handoff && check.policy == CheckPolicy::Gate {
        return Err(HANDOFF_GATE.to_string());
    }
    if !check.main_impact.is_empty() {
        if check.main_cadence.is_none() {
            return Err(MAIN_IMPACT_UNRUN.to_string());
        }
        if check.impact.is_none() && check.scope.is_none() {
            return Err(MAIN_IMPACT_UNKEYED.to_string());
        }
        for glob in &check.main_impact {
            validate_repo_glob(glob).map_err(|error| format!("mainImpact: {error}"))?;
        }
    }
    if check.when != CheckWhen::Main {
        return Ok(());
    }
    if check.main_cadence.is_none() {
        return Err(MAIN_ONLY_UNRUN.to_string());
    }
    if check.policy == CheckPolicy::Gate {
        return Err(MAIN_ONLY_GATE.to_string());
    }
    Ok(())
}

/// The merge queue lane rules that relate a check's `mergeQueue` block to its
/// other fields. A `fast` lane can admit a candidate to Pool M, so it may not
/// be a whole-tree or platform lane; a platform lane runs on the one OS its
/// check is placed on and whose verdict the project counts, and names at
/// least one trigger.
fn validate_check_merge_queue(check: &CheckCommand) -> Result<(), String> {
    use cairn_domain::merge_queue::{MergeQueueLaneRole, MergeQueueSelection};
    let Some(lane) = &check.merge_queue else {
        return Ok(());
    };
    if lane.lane == MergeQueueLaneRole::Fast {
        if lane.platform.is_some() {
            return Err(
                "mergeQueue: a `fast` lane cannot be a platform lane; declare \
                        `lane: heavy`"
                    .into(),
            );
        }
        if lane.selection == Some(MergeQueueSelection::Full) {
            return Err(
                "mergeQueue: a `fast` lane cannot declare `selection: full`; a \
                        whole-tree lane is `heavy`"
                    .into(),
            );
        }
    }
    let Some(platform) = &lane.platform else {
        return Ok(());
    };
    let os = platform.os.as_str();
    if !cairn_domain::VERDICT_PLATFORMS.contains(&os) {
        return Err(format!(
            "mergeQueue.platform.os: `{os}` is not one of {}",
            cairn_domain::VERDICT_PLATFORMS.join(", ")
        ));
    }
    let placed = check
        .executor
        .as_ref()
        .and_then(|selector| selector.os.as_deref());
    if placed.is_none_or(|placed| !placed.eq_ignore_ascii_case(os)) {
        return Err(format!(
            "mergeQueue.platform.os: `{os}` must equal the check's `executor.os` (it is {}); \
             a platform lane runs only on its platform",
            placed.map_or("absent".to_string(), |placed| format!("`{placed}`"))
        ));
    }
    if !check
        .verdict_platforms
        .iter()
        .flatten()
        .any(|platform| platform.eq_ignore_ascii_case(os))
    {
        return Err(format!(
            "mergeQueue.platform.os: `{os}` must be one of the check's `verdictPlatforms`; \
             a lane whose verdict the project does not count proves nothing"
        ));
    }
    if platform.paths.is_empty() && !platform.cfg {
        return Err(
            "mergeQueue.platform declares no trigger: name `paths`, set `cfg: true`, or both"
                .into(),
        );
    }
    for glob in &platform.paths {
        validate_repo_glob(glob).map_err(|error| format!("mergeQueue.platform.paths: {error}"))?;
    }
    Ok(())
}

/// The project `mergeQueue` block: its policy and its barrier globs.
fn validate_merge_queue(
    queue: &cairn_domain::merge_queue::MergeQueueSettings,
) -> Result<(), String> {
    queue.validate_policy()?;
    for glob in &queue.barriers {
        validate_repo_glob(glob).map_err(|error| format!("barriers: {error}"))?;
    }
    Ok(())
}

/// Log each unsupported check once per process. The config is parsed on every
/// projection and cadence, so logging per parse would repeat the same line
/// for as long as the build and the file disagree.
fn note_unsupported_checks(unsupported: &BTreeMap<String, UnsupportedCheck>) {
    static NOTED: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    if unsupported.is_empty() {
        return;
    }
    let mut noted = NOTED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (name, check) in unsupported {
        if noted.insert(format!("{name}\0{}\0{}", check.field, check.value)) {
            log::warn!(
                "project config: check `{name}` is skipped: {}",
                check.notice
            );
        }
    }
}

/// Load the project's terminal commands.
///
/// Reads `[project_path]/.cairn/config.yaml` directly without the migration
/// rewrite that `load_project_settings_read_only` performs, so it is safe on the hot
/// logical-fence policy-build path. Returns an empty list when absent or invalid.
///
/// An InTree `source` names the project's primary checkout, and an untrusted
/// project's shortcuts are not in force: the list is empty.
pub fn load_terminal_commands(
    source: &ProjectConfigSource<'_>,
) -> Vec<crate::models::TerminalCommand> {
    if untrusted_checkout(source).is_some() {
        return Vec::new();
    }
    load_project_settings_file(source)
        .map(|(file, _)| file.terminal_commands.unwrap_or_default())
        .unwrap_or_default()
}

/// The project's canonical executor setup: what placing ANY batch in the
/// project reads from the live primary checkout.
///
/// Unlike [`load_project_settings_read_only`], errors remain visible so an
/// unreadable or invalid setup policy fails before any command reaches an
/// executor. Because such a failure refuses every execution in the project,
/// this reads only the keys placement needs: a check, a backend preset, or any
/// other section the running build cannot read must not take placement down
/// with it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecutionProjectPolicy {
    pub setup_commands: Vec<String>,
    pub populate: PopulateConfig,
    /// The capabilities `requires` declares that this build knows. A name it
    /// does not know is left out here rather than refused: placement cannot
    /// honour a requirement it cannot measure, and refusing it would refuse
    /// every execution in the project. The settings parser refuses it, naming
    /// the accepted values, so the config does not land that way.
    pub requires: Vec<cairn_common::executor_protocol::ProjectCapability>,
}

/// The keys of `.cairn/config.yaml` that [`ExecutionProjectPolicy`] is read
/// from. Every other key is ignored here.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecutionPolicySection {
    #[serde(default)]
    setup_commands: Option<Vec<String>>,
    #[serde(default)]
    materialization: Option<MaterializationSettings>,
    #[serde(default)]
    requires: Option<Vec<String>>,
}

///
/// An untrusted project's `setupCommands` are not in force: the policy carries
/// none, while its population and machine requirements, which run nothing,
/// stand. The file is still read, so a broken one refuses placement whether
/// or not the project is trusted.
pub fn load_execution_project_policy(
    source: &ProjectConfigSource<'_>,
) -> Result<ExecutionProjectPolicy, String> {
    let path = source_config_path(source);
    let bytes = crate::project_source::resolve(source, crate::project_source::Revision::Live)
        .map_err(|error| {
            ProjectConfigError::Read {
                path: path.clone(),
                source: error.to_string(),
            }
            .to_string()
        })?
        .bytes;
    let Some(bytes) = bytes else {
        return Ok(ExecutionProjectPolicy::default());
    };
    let mut policy = execution_project_policy_from(&path, &bytes)?;
    if let Some(checkout) = untrusted_checkout(source).filter(|_| !policy.setup_commands.is_empty())
    {
        log::debug!(
            "{}",
            crate::library::untrusted_config_reason(checkout, "Its setup commands")
        );
        policy.setup_commands.clear();
    }
    Ok(policy)
}

/// [`ExecutionProjectPolicy`] from the bytes of a config document; `path`
/// only names it in an error.
fn execution_project_policy_from(
    path: &Path,
    bytes: &[u8],
) -> Result<ExecutionProjectPolicy, String> {
    let (_, root) = parse_project_config_root(path, bytes).map_err(|error| error.to_string())?;
    let section = match root {
        serde_yaml::Value::Null => ExecutionPolicySection::default(),
        root => serde_yaml::from_value::<ExecutionPolicySection>(root).map_err(|error| {
            ProjectConfigError::Parse {
                path: path.to_path_buf(),
                source: error.to_string(),
            }
            .to_string()
        })?,
    };
    Ok(ExecutionProjectPolicy {
        setup_commands: section.setup_commands.unwrap_or_default(),
        populate: section.materialization.unwrap_or_default().populate,
        requires: section
            .requires
            .unwrap_or_default()
            .iter()
            .filter_map(|name| cairn_common::executor_protocol::ProjectCapability::parse(name))
            .collect(),
    })
}

/// What failing to read a config document would cost the project, which is
/// what a refusal to land it has to say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnreadableConfigCost {
    /// Placement cannot load its policy, so every batch, check lane, and
    /// terminal in the project is refused.
    EveryExecution,
    /// Placement still works, but the settings do not parse: no check is
    /// planned for any commit carrying the file, and the project's terminals
    /// and Settings do not load.
    ChecksAndSettings,
}

/// A config document the running build cannot read, and what that costs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadableProjectConfig {
    pub cost: UnreadableConfigCost,
    /// The parser's own words.
    pub reason: String,
}

/// What the running build makes of one `.cairn/config.yaml` document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectConfigReading {
    /// It loads. The checks it sets aside as unsupported are listed.
    Readable {
        unsupported: BTreeMap<String, UnsupportedCheck>,
    },
    Unreadable(UnreadableProjectConfig),
}

/// Read a config document's bytes the way the running build would read it from
/// a checkout: the placement policy first, since that is what refuses every
/// execution, then the whole settings file. `None` is an absent file, which
/// reads as the defaults.
pub fn read_project_config(content: Option<&[u8]>) -> ProjectConfigReading {
    read_project_config_under(content, &CheckVocabulary::this_build())
}

fn read_project_config_under(
    content: Option<&[u8]>,
    vocabulary: &CheckVocabulary,
) -> ProjectConfigReading {
    let Some(bytes) = content else {
        return ProjectConfigReading::Readable {
            unsupported: BTreeMap::new(),
        };
    };
    let unreadable =
        |cost, reason| ProjectConfigReading::Unreadable(UnreadableProjectConfig { cost, reason });
    let path = Path::new(crate::project_source::CONFIG_REL_PATH);
    if let Err(reason) = execution_project_policy_from(path, bytes) {
        return unreadable(UnreadableConfigCost::EveryExecution, reason);
    }
    // The policy read above confirmed the bytes are UTF-8.
    let content = String::from_utf8_lossy(bytes);
    match parse_project_settings_under(&content, vocabulary) {
        Ok((settings, _)) => ProjectConfigReading::Readable {
            unsupported: settings.unsupported_checks,
        },
        Err(reason) => unreadable(UnreadableConfigCost::ChecksAndSettings, reason),
    }
}

/// What landing a branch's `.cairn/config.yaml` on the default branch would do
/// to the build that is running now, which reads the default branch's copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingConfigJudgement {
    /// Nothing changes for this build: the branch left the file as it found
    /// it, the file it lands reads with nothing new set aside, or the target's
    /// copy is already unreadable, which is not this landing's doing.
    Unaffected,
    /// The landed file would not load where the target's copy does.
    Unreadable(UnreadableProjectConfig),
    /// The landed file loads, but sets aside checks the target's copy runs or
    /// does not declare: they will not run until the app is rebuilt.
    NeedsNewerBuild(BTreeMap<String, UnsupportedCheck>),
}

/// Judge the file a branch would land, from its content at the fork point, on
/// the target, and at the branch head (`None` where the file is absent).
///
/// The head is judged, not a merge result: the two agree whenever the branch
/// is current with the target, which a base advance keeps it. Like the parse
/// gate, only what the branch changed is judged, and only positive evidence
/// counts against it: a defect the target already carries is not this
/// landing's to answer for.
pub fn judge_landing_config(
    fork: Option<&[u8]>,
    target: Option<&[u8]>,
    head: Option<&[u8]>,
) -> LandingConfigJudgement {
    judge_landing_config_under(fork, target, head, &CheckVocabulary::this_build())
}

fn judge_landing_config_under(
    fork: Option<&[u8]>,
    target: Option<&[u8]>,
    head: Option<&[u8]>,
    vocabulary: &CheckVocabulary,
) -> LandingConfigJudgement {
    if head == fork {
        return LandingConfigJudgement::Unaffected;
    }
    let on_target = read_project_config_under(target, vocabulary);
    match read_project_config_under(head, vocabulary) {
        ProjectConfigReading::Unreadable(unreadable) => match on_target {
            ProjectConfigReading::Unreadable(_) => LandingConfigJudgement::Unaffected,
            ProjectConfigReading::Readable { .. } => LandingConfigJudgement::Unreadable(unreadable),
        },
        ProjectConfigReading::Readable { mut unsupported } => {
            if let ProjectConfigReading::Readable {
                unsupported: already,
            } = on_target
            {
                unsupported.retain(|name, check| {
                    already.get(name).is_none_or(|before| {
                        (&before.field, &before.value) != (&check.field, &check.value)
                    })
                });
            }
            if unsupported.is_empty() {
                LandingConfigJudgement::Unaffected
            } else {
                LandingConfigJudgement::NeedsNewerBuild(unsupported)
            }
        }
    }
}

pub fn load_setup_commands(source: &ProjectConfigSource<'_>) -> Result<Vec<String>, String> {
    load_execution_project_policy(source).map(|policy| policy.setup_commands)
}

/// Load just the `checks` contract from a project's `.cairn/config.yaml`.
///
/// Reads the file without a migration rewrite, like
/// [`load_project_settings_read_only`] and [`load_terminal_commands`]. The synchronous `when:write` check runner calls
/// this against the project's LIVE main checkout on every sealed commit, so it
/// must stay side-effect free — a migration commit fired from inside an agent
/// run would be surprising. Returns `None` when the file is absent, invalid, or
/// declares no checks.
pub fn load_checks(source: &ProjectConfigSource<'_>) -> Option<HashMap<String, CheckCommand>> {
    load_checks_contract(source).map(|contract| contract.checks)
}

/// A project's checks contract: the checks themselves plus the node-level extra
/// inputs their `scope` closures compose in. They travel together because the
/// input selector cannot be resolved from either half alone.
#[derive(Debug, Clone, Default)]
pub struct ChecksContract {
    pub checks: HashMap<String, CheckCommand>,
    pub extra_inputs: HashMap<String, Vec<String>>,
    /// Declared checks this build cannot run. Never planned; carried so every
    /// surface that lists the contract can say why they are not running.
    pub unsupported: BTreeMap<String, UnsupportedCheck>,
    /// The wall-time budgets the same commit declares for its cadences.
    pub budgets: CheckBudgets,
}

/// Load the checks contract from a CHECKOUT without migrating. See [`load_checks`]
/// for why this path must stay side-effect free. Returns `None` when the file is
/// absent, invalid, or declares no checks.
///
/// This is the PROJECT-LEVEL read: the Settings editor and the project-wide
/// display of "what checks does this project declare". It is deliberately NOT
/// the source for a cadence — a cadence's contract comes from the commit it is
/// evaluating (core’s `execution::checks::checks_contract_at_commit`), because a
/// project-sourced contract is what let one branch's config edit rewrite every
/// sibling job's checks (CAIRN-3333).
///
/// An untrusted InTree project declares no checks in force, so this is `None`
/// for it.
pub fn load_checks_contract(source: &ProjectConfigSource<'_>) -> Option<ChecksContract> {
    if untrusted_checkout(source).is_some() {
        return None;
    }
    let (file, _) = load_project_settings_file(source).ok()?;
    checks_contract_from(file)
}

/// The checks contract carried by already-parsed settings. `None` when the file
/// declares no `checks` at all, which every caller treats as "this project has no
/// checks" rather than "an empty set of checks".
pub fn checks_contract_from(file: ProjectSettingsFile) -> Option<ChecksContract> {
    let checks = file.checks?;
    Some(ChecksContract {
        checks,
        extra_inputs: file.extra_inputs.unwrap_or_default(),
        unsupported: file.unsupported_checks,
        budgets: file.check_budgets.unwrap_or_default(),
    })
}

/// The landing rules carried by already-parsed settings; none declared is the
/// empty set, under which every path keeps the line merge.
pub fn landing_from(file: &ProjectSettingsFile) -> LandingSettings {
    file.landing.clone().unwrap_or_default()
}

/// Managed top-level config keys: the current schema fields plus the legacy keys
/// the migration removes. A top-level key on disk that is NOT in this set is a
/// user-authored key the comment-preserving merge leaves untouched.
const MANAGED_TOP_LEVEL_KEYS: &[&str] = &[
    "setupCommands",
    "terminalCommands",
    "checks",
    "extraInputs",
    "defaultBranch",
    "references",
    "materialization",
    "scratch",
    "requires",
    "worktree",
    // The retired tier keys are deliberately unmanaged: a save leaves them as
    // the user wrote them, and they convert in memory on every read.
    "models",
    "mcpServers",
    "contextualPackages",
    "landing",
    "previews",
    "pinBumps",
    "approvedCommands",
    "checkBudgets",
    "publish",
    "contribution",
    "liveAt",
    "mergeQueue",
    // Legacy keys the load-path migration strips.
    "ciCommands",
    "copyFiles",
];

static PROJECT_SETTINGS_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

/// Validated bytes to publish, or `None` for a semantic no-op. Preparation has no side effects.
pub struct PreparedProjectSettings<T> {
    pub output: T,
    pub bytes: Option<Vec<u8>>,
}

pub fn prepare_project_settings<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<PreparedProjectSettings<T>, ProjectConfigError> {
    let path = source_config_path(source);
    let original = crate::project_source::resolve(source, Revision::Live)
        .map_err(|error| ProjectConfigError::Read {
            path: path.clone(),
            source: error.to_string(),
        })?
        .bytes;
    let existing_nonempty = original
        .as_deref()
        .is_some_and(|bytes| !bytes.iter().all(u8::is_ascii_whitespace));
    let (mut settings, migration) = if existing_nonempty {
        parse_project_settings_bytes(&path, original.as_deref().unwrap())?
    } else {
        (
            ProjectSettingsFile::default(),
            ProjectConfigMigration::Current,
        )
    };
    let before = serde_yaml::to_value(&settings).map_err(|error| ProjectConfigError::Render {
        path: path.clone(),
        source: error.to_string(),
    })?;
    let had_tier_grid = settings.has_tier_grid();
    let value = mutate(&mut settings).map_err(|source| ProjectConfigError::Mutation {
        path: path.clone(),
        source,
    })?;
    let after = serde_yaml::to_value(&settings).map_err(|error| ProjectConfigError::Render {
        path: path.clone(),
        source: error.to_string(),
    })?;
    // The tier grid is read but never written, so clearing it leaves the
    // rendered value unchanged; the file still has to lose those keys.
    let retired_tier_grid = had_tier_grid && !settings.has_tier_grid();

    if before == after && migration == ProjectConfigMigration::Current && !retired_tier_grid {
        return Ok(PreparedProjectSettings {
            output: value,
            bytes: None,
        });
    }

    let rendered = render_settings_yaml(&path, original.as_deref(), existing_nonempty, &settings)?;
    parse_project_settings_bytes(&path, rendered.as_bytes())?;
    if original.as_deref() == Some(rendered.as_bytes()) {
        return Ok(PreparedProjectSettings {
            output: value,
            bytes: None,
        });
    }
    if let Some(original) = original.as_deref() {
        guard_destructive_change(&path, original, rendered.as_bytes())?;
    }

    Ok(PreparedProjectSettings {
        output: value,
        bytes: Some(rendered.into_bytes()),
    })
}

/// All writable top-level config keys. Patches replace a supplied field in full;
/// null removes its declaration. Absent fields remain unchanged.
pub const PROJECT_SETTINGS_KEYS: &[&str] = &[
    "setupCommands",
    "terminalCommands",
    "checks",
    "extraInputs",
    "defaultBranch",
    "references",
    "materialization",
    "tierDefaults",
    "activeBackend",
    "backends",
    "models",
    "mcpServers",
    "contextualPackages",
    "pinBumps",
    "approvedCommands",
    "landing",
    "scratch",
    "requires",
    "checkBudgets",
    "publish",
    "contribution",
    "liveAt",
    "mergeQueue",
];

/// Validate a newly supplied Workspace field, including keys serde normally ignores.
/// Existing documents still use the tolerant canonical parser; unrelated future
/// declarations must survive an edit made by an older build.
pub fn validate_workspace_settings_field(
    key: &str,
    value: &serde_json::Value,
) -> Result<(), String> {
    if !PROJECT_SETTINGS_KEYS.contains(&key) {
        return Err(format!("unknown config field '{key}'"));
    }
    if value.is_null() {
        return Ok(());
    }
    // Reading tolerates a value this build does not know; a save it makes
    // need not write one.
    if key == "liveAt" {
        return match value.as_str() {
            Some(raw) if LiveAt::parse(Some(raw)).is_ok() => Ok(()),
            _ => Err(format!(
                "liveAt is one of {}; got {value}",
                LiveAt::VALUES.join(", ")
            )),
        };
    }
    let content = serde_yaml::to_string(&serde_json::json!({key:value}))
        .map_err(|error| error.to_string())?;
    let (settings, _) = parse_project_settings(&content)?;
    if !settings.unsupported_checks.is_empty() {
        return Err(format!(
            "new check declarations contain unsupported fields or vocabulary: {:?}",
            settings.unsupported_checks
        ));
    }
    let mut ignored = Vec::new();
    let _: LegacyProjectSettingsFile =
        serde_ignored::deserialize(serde_yaml::Deserializer::from_str(&content), |path| {
            ignored.push(path.to_string())
        })
        .map_err(|error| error.to_string())?;
    if key == "checks" {
        if let Some(checks) = value.as_object() {
            for (name, check) in checks {
                let content = serde_yaml::to_string(check).map_err(|error| error.to_string())?;
                let _: CheckCommand = serde_ignored::deserialize(
                    serde_yaml::Deserializer::from_str(&content),
                    |path| ignored.push(format!("checks.{name}.{path}")),
                )
                .map_err(|error| error.to_string())?;
            }
        }
    }
    if ignored.is_empty() {
        Ok(())
    } else {
        Err(format!("unknown config field(s): {}", ignored.join(", ")))
    }
}

/// Prepare a document edit without losing retired fields or unsupported checks.
/// The canonical parser validates the complete result before it can be published.
pub fn prepare_project_settings_document<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut serde_yaml::Mapping) -> Result<T, String>,
) -> Result<PreparedProjectSettings<T>, ProjectConfigError> {
    let path = source_config_path(source);
    let original = crate::project_source::resolve(source, Revision::Live)
        .map_err(|error| ProjectConfigError::Read {
            path: path.clone(),
            source: error.to_string(),
        })?
        .bytes;
    let mut root = match original.as_deref() {
        Some(bytes) => {
            parse_project_settings_bytes(&path, bytes)?;
            match parse_project_config_root(&path, bytes)?.1 {
                serde_yaml::Value::Mapping(root) => root,
                _ => serde_yaml::Mapping::new(),
            }
        }
        None => serde_yaml::Mapping::new(),
    };
    let before = root.clone();
    let output = mutate(&mut root).map_err(|source| ProjectConfigError::Mutation {
        path: path.clone(),
        source,
    })?;
    if root == before {
        return Ok(PreparedProjectSettings {
            output,
            bytes: None,
        });
    }
    let rendered = if let Some(original) = original.as_deref().filter(|bytes| !bytes.is_empty()) {
        let original = std::str::from_utf8(original).expect("validated UTF-8");
        super::yaml_edit::merge_into_yaml(original, &root, PROJECT_SETTINGS_KEYS)
    } else {
        serde_yaml::to_string(&root).map_err(|error| error.to_string())
    }
    .map_err(|source| ProjectConfigError::Render {
        path: path.clone(),
        source,
    })?;
    parse_project_settings_bytes(&path, rendered.as_bytes())?;
    Ok(PreparedProjectSettings {
        output,
        bytes: Some(rendered.into_bytes()),
    })
}

/// Why a prepared settings edit cannot be carried onto a moved document.
#[derive(Debug)]
pub enum SettingsRebaseError {
    /// Both sides changed these dotted key paths, to different values.
    Conflict(Vec<String>),
    Invalid(ProjectConfigError),
}

/// Carry a settings edit onto a document that moved after it was prepared.
///
/// `base` is the document the edit was prepared from, `ours` the bytes it
/// prepared, and `head` the document now current. Every value the edit changed
/// is applied to `head`, key by key and recursing through mappings, so edits to
/// different keys (or different entries of one mapping) both survive. A value
/// both sides changed differently is a conflict, named by its key path. The
/// result keeps `head`'s formatting and passes the canonical parser. `None`
/// means `head` already holds the result.
pub fn rebase_project_settings(
    path: &Path,
    base: Option<&[u8]>,
    ours: &[u8],
    head: Option<&[u8]>,
) -> Result<Option<Vec<u8>>, SettingsRebaseError> {
    fn nonempty(bytes: Option<&[u8]>) -> Option<&[u8]> {
        bytes.filter(|bytes| !bytes.iter().all(u8::is_ascii_whitespace))
    }
    let root = |bytes: Option<&[u8]>| -> Result<serde_yaml::Mapping, SettingsRebaseError> {
        Ok(match nonempty(bytes) {
            Some(bytes) => match parse_project_config_root(path, bytes)
                .map_err(SettingsRebaseError::Invalid)?
                .1
            {
                serde_yaml::Value::Mapping(root) => root,
                _ => serde_yaml::Mapping::new(),
            },
            None => serde_yaml::Mapping::new(),
        })
    };
    let (base_root, ours_root, head_root) = (root(base)?, root(Some(ours))?, root(head)?);
    let mut conflicts = Vec::new();
    let merged = merge_settings_mappings("", &base_root, &ours_root, &head_root, &mut conflicts);
    if !conflicts.is_empty() {
        return Err(SettingsRebaseError::Conflict(conflicts));
    }
    if merged == head_root {
        return Ok(None);
    }
    let rendered = match nonempty(head) {
        Some(head) => {
            let head = std::str::from_utf8(head).expect("parsed as UTF-8 above");
            // The merged mapping is the whole document, so every key it drops
            // is deleted, not only the schema's own.
            let present: Vec<&str> = head_root
                .keys()
                .filter_map(serde_yaml::Value::as_str)
                .collect();
            let managed: Vec<&str> = PROJECT_SETTINGS_KEYS
                .iter()
                .copied()
                .chain(present)
                .collect();
            super::yaml_edit::merge_into_yaml(head, &merged, &managed)
        }
        None => serde_yaml::to_string(&merged).map_err(|error| error.to_string()),
    }
    .map_err(|source| {
        SettingsRebaseError::Invalid(ProjectConfigError::Render {
            path: path.to_path_buf(),
            source,
        })
    })?;
    parse_project_settings_bytes(path, rendered.as_bytes())
        .map_err(SettingsRebaseError::Invalid)?;
    Ok(Some(rendered.into_bytes()))
}

fn merge_settings_mappings(
    prefix: &str,
    base: &serde_yaml::Mapping,
    ours: &serde_yaml::Mapping,
    theirs: &serde_yaml::Mapping,
    conflicts: &mut Vec<String>,
) -> serde_yaml::Mapping {
    let mut merged = serde_yaml::Mapping::new();
    for key in theirs
        .keys()
        .chain(ours.keys().filter(|key| !theirs.contains_key(*key)))
    {
        let label = match key {
            serde_yaml::Value::String(key) => key.clone(),
            other => serde_yaml::to_string(other)
                .unwrap_or_default()
                .trim()
                .to_owned(),
        };
        let path = if prefix.is_empty() {
            label
        } else {
            format!("{prefix}.{label}")
        };
        if let Some(value) = merge_settings_value(
            path,
            base.get(key),
            ours.get(key),
            theirs.get(key),
            conflicts,
        ) {
            merged.insert(key.clone(), value);
        }
    }
    merged
}

fn merge_settings_value(
    path: String,
    base: Option<&serde_yaml::Value>,
    ours: Option<&serde_yaml::Value>,
    theirs: Option<&serde_yaml::Value>,
    conflicts: &mut Vec<String>,
) -> Option<serde_yaml::Value> {
    if ours == base {
        return theirs.cloned();
    }
    if theirs == base || theirs == ours {
        return ours.cloned();
    }
    // Never combine two drafts into a policy neither writer approved.
    if path == "contribution" {
        conflicts.push(path);
        return theirs.cloned();
    }
    match (base, ours, theirs) {
        (
            None | Some(serde_yaml::Value::Mapping(_)),
            Some(serde_yaml::Value::Mapping(ours)),
            Some(serde_yaml::Value::Mapping(theirs)),
        ) => {
            let empty = serde_yaml::Mapping::new();
            let base = base
                .and_then(serde_yaml::Value::as_mapping)
                .unwrap_or(&empty);
            Some(serde_yaml::Value::Mapping(merge_settings_mappings(
                &path, base, ours, theirs, conflicts,
            )))
        }
        _ => {
            conflicts.push(path);
            theirs.cloned()
        }
    }
}

/// Mutate project settings as one process-wide, fail-closed transaction.
///
/// Existing non-empty documents are always updated through the preserving YAML
/// merge. A missing or empty file may be serialized from scratch. The rendered
/// bytes are canonically reparsed and atomically replaced for unversioned
/// directories. Versioned project changes are refused before persistence: they
/// must be authored on a review branch through the ordinary file transaction.
pub fn mutate_project_settings<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, ProjectConfigError> {
    let result = mutate_project_settings_inner(source, mutate);
    if let Err(error) = &result {
        log::error!("{error}");
    }
    result
}

fn mutate_project_settings_inner<T>(
    source: &ProjectConfigSource<'_>,
    mutate: impl FnOnce(&mut ProjectSettingsFile) -> Result<T, String>,
) -> Result<T, ProjectConfigError> {
    let lock = PROJECT_SETTINGS_LOCK.get_or_init(|| Mutex::new(()));
    let _guard = lock
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let ProjectConfigSource::InTree {
        checkout: project_path,
    } = source
    else {
        return Err(ProjectConfigError::Mutation { path: source_config_path(source), source: "Workspace settings must be published through the authenticated config-store transaction".into() });
    };
    let path = source_config_path(source);
    let prepared = prepare_project_settings(source, mutate)?;
    let Some(rendered) = prepared.bytes else {
        return Ok(prepared.output);
    };
    super::ensure_project_config_write_allowed(Some(project_path)).map_err(|source| {
        ProjectConfigError::Mutation {
            path: path.clone(),
            source,
        }
    })?;
    let parent = path.parent().expect("project config always has a parent");
    std::fs::create_dir_all(parent).map_err(|error| ProjectConfigError::Persist {
        path: path.clone(),
        source: format!("failed to create config directory: {error}"),
    })?;
    let mut temporary =
        tempfile::NamedTempFile::new_in(parent).map_err(|error| ProjectConfigError::Persist {
            path: path.clone(),
            source: format!("failed to create temporary file: {error}"),
        })?;
    temporary
        .write_all(rendered.as_slice())
        .and_then(|()| temporary.as_file().sync_all())
        .map_err(|error| ProjectConfigError::Persist {
            path: path.clone(),
            source: format!("failed to write and sync temporary file: {error}"),
        })?;
    temporary
        .persist(&path)
        .map_err(|error| ProjectConfigError::Persist {
            path: path.clone(),
            source: format!("failed to atomically replace config: {}", error.error),
        })?;

    Ok(prepared.output)
}

impl ProjectSettingsFile {
    /// Whether this file still carries any of the retired tier grid keys.
    pub fn has_tier_grid(&self) -> bool {
        self.tier_defaults.is_some() || self.active_backend.is_some() || self.backends.is_some()
    }
}

/// A project's tier overrides (`tierDefaults`, a legacy `activeBackend`,
/// `backends` cells) converted into a `models` overlay over the workspace's
/// conversion, with the notes the project's grid adds. `None` when the project
/// overrides no part of the grid.
///
/// The project's effective grid is the workspace's with the overrides merged
/// the way the tier resolver merged them: `activeBackend` first as every
/// tier's default, then `tierDefaults` tier by tier, then `backends` cell by
/// cell. Both grids are converted and the overlay is their difference, so the
/// workspace's pools with this overlay laid over them are exactly the
/// project's grid converted.
pub fn convert_project_tiers(
    file: &ProjectSettingsFile,
    workspace: &crate::settings::LegacyGrid,
    enabled: &[String],
) -> Option<(crate::allotment::ModelsOverlay, Vec<String>)> {
    if !file.has_tier_grid() {
        return None;
    }
    let mut project = workspace.clone();
    if let Some(backend) = file.legacy_active_backend() {
        project.tier_defaults =
            crate::legacy_presets::tier_defaults_from_single_backend(backend, &project.tiers);
    }
    if let Some(tier_defaults) = &file.tier_defaults {
        for (tier, backend) in tier_defaults {
            project.tier_defaults.insert(tier.clone(), backend.clone());
        }
    }
    if let Some(backends) = &file.backends {
        for (backend, cells) in backends {
            let entry = project.backends.entry(backend.clone()).or_default();
            for (tier, preset) in cells {
                entry.insert(tier.clone(), preset.clone());
            }
        }
    }
    let base = crate::allotment::convert_tiers(&workspace.as_tiers(), enabled, None);
    let target = crate::allotment::convert_tiers(&project.as_tiers(), enabled, None);
    let notes = target
        .notes
        .into_iter()
        .filter(|note| !base.notes.contains(note))
        .collect();
    Some((
        crate::allotment::ModelsOverlay::between(&base.models, &target.models),
        notes,
    ))
}

/// Test helper for exercising complete typed replacements through the transaction.
/// It still receives all strict loading, merge, guard, and persistence guarantees.
#[cfg(any(test, feature = "test-utils"))]
pub fn save_project_settings(
    source: &ProjectConfigSource<'_>,
    settings: &ProjectSettingsFile,
) -> Result<(), String> {
    mutate_project_settings(source, |current| {
        *current = settings.clone();
        Ok(())
    })
    .map_err(|error| error.to_string())
}

/// The settings as the document they render to: the typed fields, plus every
/// unsupported check written back exactly as it was declared. A check the
/// caller declared under the same name replaces it, since that is an edit of
/// the check rather than a failure to read it.
fn settings_document(
    path: &Path,
    settings: &ProjectSettingsFile,
) -> Result<serde_yaml::Value, ProjectConfigError> {
    let mut document =
        serde_yaml::to_value(settings).map_err(|error| ProjectConfigError::Render {
            path: path.to_path_buf(),
            source: error.to_string(),
        })?;
    if settings.unsupported_checks.is_empty() {
        return Ok(document);
    }
    let serde_yaml::Value::Mapping(root) = &mut document else {
        return Ok(document);
    };
    let checks = root
        .entry(serde_yaml::Value::String("checks".to_string()))
        .or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
    if let serde_yaml::Value::Mapping(checks) = checks {
        for (name, unsupported) in &settings.unsupported_checks {
            checks
                .entry(serde_yaml::Value::String(name.clone()))
                .or_insert_with(|| unsupported.declared.clone());
        }
    }
    Ok(document)
}

fn render_settings_yaml(
    path: &Path,
    original: Option<&[u8]>,
    existing_nonempty: bool,
    settings: &ProjectSettingsFile,
) -> Result<String, ProjectConfigError> {
    let target_value = settings_document(path, settings)?;
    let target_mapping = match &target_value {
        serde_yaml::Value::Mapping(m) => m,
        _ => {
            return Err(ProjectConfigError::Render {
                path: path.to_path_buf(),
                source: "project settings did not serialize to a mapping".to_string(),
            })
        }
    };

    if existing_nonempty {
        let original = std::str::from_utf8(original.expect("nonempty content must exist"))
            .map_err(|error| ProjectConfigError::InvalidUtf8 {
                path: path.to_path_buf(),
                source: error.to_string(),
            })?;
        return super::yaml_edit::merge_into_yaml(original, target_mapping, MANAGED_TOP_LEVEL_KEYS)
            .map_err(|error| ProjectConfigError::Render {
                path: path.to_path_buf(),
                source: format!("comment-preserving merge refused the existing document: {error}"),
            });
    }

    let yaml =
        serde_yaml::to_string(&target_value).map_err(|error| ProjectConfigError::Render {
            path: path.to_path_buf(),
            source: error.to_string(),
        })?;
    Ok(format!("# Cairn Project Configuration\n{}", yaml))
}

fn guard_destructive_change(
    path: &Path,
    before: &[u8],
    after: &[u8],
) -> Result<(), ProjectConfigError> {
    fn non_comment_lines(bytes: &[u8]) -> usize {
        String::from_utf8_lossy(bytes)
            .lines()
            .filter(|line| {
                let line = line.trim();
                !line.is_empty() && !line.starts_with('#')
            })
            .count()
    }
    let before_lines = non_comment_lines(before);
    let after_lines = non_comment_lines(after);
    let removes_half_lines = before_lines >= 20 && after_lines.saturating_mul(2) <= before_lines;
    let removes_half_bytes = before.len() >= 1024 && after.len().saturating_mul(2) <= before.len();
    if removes_half_lines || removes_half_bytes {
        return Err(ProjectConfigError::DestructiveChange {
            path: path.to_path_buf(),
            before_lines,
            after_lines,
            before_bytes: before.len(),
            after_bytes: after.len(),
        });
    }
    Ok(())
}

/// The single comments-only template for either configuration source.
pub fn default_project_config_template() -> &'static str {
    r#"# Cairn Project Configuration
#
# This file configures how Cairn works with this project.
# InTree projects share this file through repository version control.
# Workspace projects publish it through the project settings resource.
#
# Build-cell population: control which gitignored content is pre-populated.
# Paths matching 'copy' patterns are copied from the main repo into each cell.
# Unmatched paths are skipped — setup commands handle the rest.
#
# materialization:
#   populate:
#     copy:
#       - ".env"
#       - ".env.*"

# Commands to run when setting up a new worktree
# setupCommands:
#   - npm install

# Quick-access terminal commands
# terminalCommands:
#   - name: Dev Server
#     command: npm run dev
#   - name: Tests (watch)
#     command: npm test -- --watch

# Default branch for the project (defaults to 'main')
# defaultBranch: main

# External reference repositories and directories
# references:
#   - name: docs
#     git: https://github.com/org/docs.git
#     description: Project documentation
#   - name: specs
#     path: ~/Documents/specs
#     description: Hardware specifications
"#
}

/// Create a default project config file with commented template
pub fn create_default_project_config(project_path: &Path) -> Result<(), String> {
    let path = crate::project_source::live_config_path(project_path);

    // Don't overwrite existing config
    if path.exists() {
        return Ok(());
    }

    // Ensure .cairn directory exists
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("Failed to create .cairn directory: {}", e))?;
    }

    std::fs::write(&path, default_project_config_template())
        .map_err(|e| format!("Failed to write project config template: {}", e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    const Q8_CONTRIBUTION: &str = r#"
upstream:
  repository: ignored/wrong-parent
  defaultBranch: ignored-branch
futureField: { ignored: true }
contribution:
  body:
    source: upstream-template
    path: .github/pull_request_template.md
  humanFields:
    - name: tldr
      anchor: { heading: "TLDR" }
      obtain: operator
      required: true
  checkboxes: agent-fills-verified
  checks:
    - name: tests
      command: pytest -q
  commits:
    shape: squash
    signoff: false
    message: free
    branchPrefix: ""
  links:
    issue: optional
    contributorAgreement: none
    aiDisclosure: { required: false, text: "" }
  draft: false
"#;

    #[test]
    fn contribution_q8_round_trip_and_defaults() {
        let (absent, _) = parse_project_settings("upstream: ignored\n").unwrap();
        assert!(absent.contribution.is_none());
        let (empty, _) = parse_project_settings("contribution: {}\n").unwrap();
        let default = empty.contribution.unwrap();
        assert_eq!(default, ContributionSettings::default());
        assert_eq!(
            serde_json::to_value(default).unwrap(),
            serde_json::json!({
                "body": {"source": "freeform"},
                "humanFields": [],
                "checkboxes": "leave-for-operator",
                "checks": [],
                "commits": {"shape": "preserve", "signoff": false, "message": "free"},
                "links": {
                    "issue": "none", "contributorAgreement": "none",
                    "aiDisclosure": {"required": false, "text": ""}
                },
                "draft": false
            })
        );

        for (declaration, expected) in [
            ("none", ContributorAgreement::None),
            (
                "{ kind: cla, note: Sign once }",
                ContributorAgreement::Agreement(ContributorAgreementNote {
                    kind: ContributorAgreementKind::Cla,
                    note: "Sign once".into(),
                }),
            ),
            (
                "{ kind: dco, note: Sign every commit }",
                ContributorAgreement::Agreement(ContributorAgreementNote {
                    kind: ContributorAgreementKind::Dco,
                    note: "Sign every commit".into(),
                }),
            ),
        ] {
            let yaml = Q8_CONTRIBUTION.replace(
                "contributorAgreement: none",
                &format!("contributorAgreement: {declaration}"),
            );
            let (file, needs_migration) = parse_project_settings(&yaml).unwrap();
            assert!(!needs_migration);
            assert!(file.default_branch.is_none());
            assert!(file.checks.is_none());
            let contribution = file.contribution.as_ref().unwrap();
            assert_eq!(contribution.links.contributor_agreement, expected);
            let saved = serde_yaml::to_value(&file).unwrap();
            let original: serde_yaml::Value = serde_yaml::from_str(&yaml).unwrap();
            assert_eq!(saved["contribution"], original["contribution"]);
            let round_trip = serde_yaml::to_string(&saved).unwrap();
            let (reopened, _) = parse_project_settings(&round_trip).unwrap();
            assert_eq!(file.contribution, reopened.contribution);
        }
    }

    #[test]
    fn contribution_diagnostics_name_the_field_and_its_container() {
        for (field, parent, replacement) in [
            ("drafft", "contribution", ("draft: false", "drafft: false")),
            ("paht", "contribution.body", ("path:", "paht:")),
            (
                "requird",
                "contribution.humanFields[0]",
                ("required: true", "requird: true"),
            ),
            (
                "heding",
                "contribution.humanFields[0].anchor",
                ("heading:", "heding:"),
            ),
            ("comand", "contribution.checks[0]", ("command:", "comand:")),
            ("signof", "contribution.commits", ("signoff:", "signof:")),
            ("isssue", "contribution.links", ("issue:", "isssue:")),
            (
                "kindd",
                "contribution.links.contributorAgreement",
                (
                    "contributorAgreement: none",
                    "contributorAgreement: { kindd: cla, note: Sign once }",
                ),
            ),
            ("txt", "contribution.links.aiDisclosure", ("text:", "txt:")),
        ] {
            let yaml = Q8_CONTRIBUTION.replace(replacement.0, replacement.1);
            let error = parse_project_settings(&yaml).unwrap_err();
            assert!(error.contains(parent) && error.contains(field), "{error}");
        }

        for (path, old, new) in [
            ("body.source", "upstream-template", "upstreamTemplate"),
            ("humanFields[0].obtain", "obtain: operator", "obtain: agent"),
            ("checkboxes", "agent-fills-verified", "fill-all"),
            ("commits.shape", "shape: squash", "shape: merge"),
            ("commits.message", "message: free", "message: random"),
            ("links.issue", "issue: optional", "issue: always"),
            (
                "links.contributorAgreement",
                "contributorAgreement: none",
                "contributorAgreement: waived",
            ),
            (
                "links.contributorAgreement.kind",
                "contributorAgreement: none",
                "contributorAgreement: { kind: unknown, note: Sign once }",
            ),
        ] {
            let error = parse_project_settings(&Q8_CONTRIBUTION.replace(old, new)).unwrap_err();
            assert!(error.contains(&format!("contribution.{path}")), "{error}");
        }
    }

    #[test]
    fn contribution_rejects_invalid_paths_and_ambiguous_names() {
        for body in [
            "{ source: upstream-template }",
            "{ source: file }",
            "{ source: freeform, path: template.md }",
            "{ source: freeform, path: null }",
            "{ source: file, path: '' }",
            "{ source: file, path: /absolute.md }",
            "{ source: file, path: C:/absolute.md }",
            "{ source: file, path: drafts/../template.md }",
            r"{ source: file, path: 'drafts\template.md' }",
            "{ source: file, path: drafts/ }",
            "{ source: file, path: drafts./template.md }",
            "{ source: file, path: drafts/AUX.md }",
        ] {
            let error =
                parse_project_settings(&format!("contribution: {{ body: {body} }}")).unwrap_err();
            assert!(
                error.contains("contribution.body") && error.contains("path"),
                "{error}"
            );
        }
        let (file, _) = parse_project_settings(
            "contribution: { body: { source: file, path: drafts/template.md } }",
        )
        .unwrap();
        assert_eq!(
            file.contribution.unwrap().body.source,
            ContributionBodySource::File
        );

        for (block, path) in [
            ("humanFields: [{name: ' ', anchor: {heading: TLDR}, obtain: operator, required: true}]", "humanFields[0].name"),
            ("humanFields: [{name: tldr, anchor: {heading: ' '}, obtain: operator, required: true}]", "humanFields[0].anchor.heading"),
            ("humanFields: [{name: tldr, anchor: {heading: TLDR}, obtain: operator, required: true}, {name: tldr, anchor: {heading: Summary}, obtain: operator-confirms-agent-draft, required: false}]", "humanFields[1].name"),
            ("checks: [{name: '', command: pytest}]", "checks[0].name"),
            ("checks: [{name: tests, command: ' ' }]", "checks[0].command"),
            ("checks: [{name: tests, command: pytest}, {name: tests, command: other}]", "checks[1].name"),
        ] {
            let error =
                parse_project_settings(&format!("contribution:\n  {block}")).unwrap_err();
            assert!(error.contains(&format!("contribution.{path}")), "{error}");
        }
    }

    #[test]
    fn a_settings_rebase_keeps_both_edits_and_names_a_key_both_changed() {
        let path = Path::new("config.yaml");
        let base = b"# kept\nsetupCommands: [a]\nmcpServers:\n  one: {command: one}\n";
        let ours =
            b"# kept\nsetupCommands: [a]\nmcpServers:\n  one: {command: one}\n  two: {command: two}\n";
        let head = b"# kept\nsetupCommands: [b]\nmcpServers:\n  one: {command: one}\n  three: {command: three}\n";
        let merged = rebase_project_settings(path, Some(base), ours, Some(head))
            .unwrap()
            .unwrap();
        let merged = String::from_utf8(merged).unwrap();
        assert!(merged.starts_with("# kept\n"), "{merged}");
        let (settings, _) = parse_project_settings(&merged).unwrap();
        assert_eq!(settings.setup_commands.unwrap(), ["b"]);
        let mut servers: Vec<_> = settings.mcp_servers.unwrap().into_keys().collect();
        servers.sort();
        assert_eq!(servers, ["one", "three", "two"]);
        // HEAD already holds the edit.
        assert!(rebase_project_settings(path, Some(base), ours, Some(ours))
            .unwrap()
            .is_none());
        let conflicting = b"# kept\nsetupCommands: [c]\nmcpServers:\n  one: {command: changed}\n";
        match rebase_project_settings(path, Some(base), conflicting, Some(head)) {
            Err(SettingsRebaseError::Conflict(keys)) => assert_eq!(keys, ["setupCommands"]),
            other => panic!("expected a conflict, got {other:?}"),
        }
        let both = b"setupCommands: [a]\nmcpServers:\n  one: {command: mine}\n";
        let theirs = b"setupCommands: [a]\nmcpServers:\n  one: {command: theirs}\n";
        match rebase_project_settings(path, Some(base), both, Some(theirs)) {
            Err(SettingsRebaseError::Conflict(keys)) => {
                assert_eq!(keys, ["mcpServers.one.command"])
            }
            other => panic!("expected a conflict, got {other:?}"),
        }
    }

    #[test]
    fn contribution_rebase_refuses_to_combine_concurrent_replacements() {
        let path = Path::new("config.yaml");
        let base = b"contribution: {}\n";
        let ours = b"contribution: {draft: true}\n";
        let head = b"contribution: {commits: {signoff: true}}\n";
        match rebase_project_settings(path, Some(base), ours, Some(head)) {
            Err(SettingsRebaseError::Conflict(keys)) => assert_eq!(keys, ["contribution"]),
            other => panic!("expected a conflict, got {other:?}"),
        }
    }

    /// Record the checkout at `path` as a trusted project, so what its config
    /// declares is in force.
    fn trusted(path: &Path) {
        crate::library::trust::set(path, "test", crate::library::ProjectTrust::Trusted);
    }

    #[test]
    fn an_untrusted_project_runs_nothing_its_config_declares() {
        let temp = TempDir::new().unwrap();
        let project = temp.path();
        let config_path = project.join(crate::project_source::CONFIG_REL_PATH);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(
            &config_path,
            "defaultBranch: trunk\nsetupCommands: [bun install]\n\
             checks:\n  lint:\n    command: bun run lint\n\
             terminalCommands:\n  - name: Dev\n    command: bun dev\n\
             materialization:\n  populate:\n    copy: [.env]\n",
        )
        .unwrap();
        let source = ProjectConfigSource::InTree { checkout: project };

        let policy = load_execution_project_policy(&source).unwrap();
        assert!(policy.setup_commands.is_empty(), "{policy:?}");
        assert_eq!(
            policy.populate.copy,
            vec![".env"],
            "population runs nothing"
        );
        assert!(load_checks_contract(&source).is_none());
        assert!(load_terminal_commands(&source).is_empty());
        let in_force = load_project_settings_in_force(&source);
        assert!(in_force.setup_commands.is_none() && in_force.checks.is_none());
        assert_eq!(
            in_force.default_branch.as_deref(),
            Some("trunk"),
            "the base a project's branches are cut from does not wait on trust"
        );

        trusted(project);
        assert_eq!(
            load_execution_project_policy(&source)
                .unwrap()
                .setup_commands,
            vec!["bun install"]
        );
        assert!(load_checks_contract(&source)
            .unwrap()
            .checks
            .contains_key("lint"));
        assert_eq!(load_terminal_commands(&source).len(), 1);
        assert!(load_project_settings_in_force(&source).checks.is_some());
        crate::library::trust::remove(project);
    }

    #[test]
    fn workspace_settings_prepare_exact_snapshot_without_touching_files() {
        struct Snapshot;
        impl crate::project_source::WorkspaceSnapshotAccess for Snapshot {
            fn project_id(&self) -> &str {
                "stable"
            }
            fn sha(&self) -> &str {
                "sealed"
            }
            fn definitions_root(&self) -> &Path {
                Path::new("/must-not-read")
            }
            fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
                assert_eq!(path, "config.yaml");
                Ok(Some(
                    b"# retained\nsetupCommands: [store]\nactiveBackend: claude\n".to_vec(),
                ))
            }
        }
        let source = ProjectConfigSource::Workspace {
            snapshot: &Snapshot,
        };
        assert!(validate_workspace_settings_field(
            "materialization",
            &serde_json::json!({"poplate": {}})
        )
        .is_err());
        assert!(validate_workspace_settings_field(
            "checks",
            &serde_json::json!({"unit":{"command":"true", "typo":true}})
        )
        .is_err());
        assert!(validate_workspace_settings_field(
            "checks",
            &serde_json::json!({"unit":{"command":"true", "policy":"gate", "when":"review"}})
        )
        .is_ok());
        assert_eq!(load_setup_commands(&source).unwrap(), vec!["store"]);
        let prepared = prepare_project_settings_document(&source, |root| {
            root.remove(serde_yaml::Value::String("activeBackend".into()));
            root.insert(
                serde_yaml::Value::String("scratch".into()),
                serde_yaml::from_str("ceilingMiB: 7").unwrap(),
            );
            Ok(42)
        })
        .unwrap();
        assert_eq!(prepared.output, 42);
        let bytes = prepared.bytes.unwrap();
        let content = std::str::from_utf8(&bytes).unwrap();
        assert!(content.contains("# retained"));
        let settings = parse_project_settings(content).unwrap().0;
        assert!(settings.active_backend.is_none());
        assert_eq!(settings.scratch.unwrap().ceiling_mib, Some(7));
        assert!(prepare_project_settings_document(&source, |_| Ok(()))
            .unwrap()
            .bytes
            .is_none());
        assert!(prepare_project_settings_document(&source, |root| {
            root.insert(
                serde_yaml::Value::String("scratch".into()),
                serde_yaml::from_str("typo: 7").unwrap(),
            );
            Ok(())
        })
        .is_err());
        assert!(mutate_project_settings(&source, |_| Ok(())).is_err());
    }

    #[test]
    fn strict_loader_distinguishes_missing_invalid_utf8_parse_and_root() {
        let temp = TempDir::new().unwrap();
        let path = crate::project_source::live_config_path(temp.path());
        assert!(matches!(
            load_project_settings_strict(&ProjectConfigSource::InTree {
                checkout: temp.path()
            }),
            Err(ProjectConfigError::Missing { .. })
        ));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, [0xff]).unwrap();
        assert!(matches!(
            load_project_settings_strict(&ProjectConfigSource::InTree {
                checkout: temp.path()
            }),
            Err(ProjectConfigError::InvalidUtf8 { .. })
        ));
        std::fs::write(&path, "checks: [").unwrap();
        assert!(matches!(
            load_project_settings_strict(&ProjectConfigSource::InTree {
                checkout: temp.path()
            }),
            Err(ProjectConfigError::Parse { .. })
        ));
        std::fs::write(&path, "- list\n").unwrap();
        assert!(matches!(
            load_project_settings_strict(&ProjectConfigSource::InTree {
                checkout: temp.path()
            }),
            Err(ProjectConfigError::InvalidRoot { .. })
        ));
    }

    #[test]
    fn generated_template_loads_as_defaults_and_yields_execution_policy() {
        let temp = TempDir::new().unwrap();
        create_default_project_config(temp.path()).unwrap();

        let (settings, migration) = load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        })
        .unwrap();
        assert_eq!(
            serde_yaml::to_string(&settings).unwrap(),
            serde_yaml::to_string(&ProjectSettingsFile::default()).unwrap()
        );
        assert_eq!(migration, ProjectConfigMigration::Current);

        let policy = load_execution_project_policy(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        })
        .unwrap();
        assert_eq!(policy, ExecutionProjectPolicy::default());
    }

    #[test]
    fn saving_onto_generated_template_preserves_comments_and_appends_keys() {
        let temp = TempDir::new().unwrap();
        create_default_project_config(temp.path()).unwrap();
        let config_path = crate::project_source::live_config_path(temp.path());
        let template = std::fs::read_to_string(&config_path).unwrap();

        let settings = ProjectSettingsFile {
            default_branch: Some("develop".to_string()),
            setup_commands: Some(vec!["bun install".to_string()]),
            ..Default::default()
        };
        save_project_settings(
            &ProjectConfigSource::InTree {
                checkout: temp.path(),
            },
            &settings,
        )
        .unwrap();

        let written = std::fs::read_to_string(&config_path).unwrap();
        assert!(
            written.starts_with(&template),
            "comment template must survive"
        );
        let (reloaded, _) = load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        })
        .unwrap();
        assert_eq!(reloaded.default_branch.as_deref(), Some("develop"));
        assert_eq!(
            reloaded.setup_commands,
            Some(vec!["bun install".to_string()])
        );
    }

    #[test]
    fn requires_declares_machine_capabilities_strictly_for_settings_and_tolerantly_for_placement() {
        use cairn_common::executor_protocol::ProjectCapability;
        let (parsed, _) = parse_project_settings("requires: [github-credential]\n").unwrap();
        assert_eq!(
            parsed.requires,
            Some(vec![ProjectCapability::GithubCredential])
        );
        parse_project_settings("requires: [gpu]\n").expect_err("an unknown capability is refused");

        let path = Path::new(".cairn/config.yaml");
        let policy =
            execution_project_policy_from(path, b"requires: [gpu, github-credential]\n").unwrap();
        assert_eq!(
            policy.requires,
            [ProjectCapability::GithubCredential],
            "placement keeps what it knows rather than refusing the project"
        );
    }

    #[test]
    fn scratch_ceiling_parses_strictly_and_defaults_to_512_mib() {
        let parsed: ProjectSettingsFile =
            serde_yaml::from_str("scratch:\n  ceilingMiB: 2048\n").unwrap();
        assert_eq!(
            ScratchSettings::ceiling_bytes(parsed.scratch.as_ref()),
            2048 * 1024 * 1024
        );
    }

    #[test]
    fn publish_parses_strictly() {
        let (parsed, _) = parse_project_settings(
            "publish:\n  liveTargets: [x86_64-unknown-linux-gnu, aarch64-unknown-linux-gnu]\n",
        )
        .unwrap();
        assert_eq!(
            parsed.publish.unwrap().live_targets,
            ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"]
        );
    }

    #[test]
    fn check_budgets_parse_strictly_and_ride_the_checks_contract() {
        let (parsed, _) = parse_project_settings(
            "checks:\n  lint:\n    command: 'true'\ncheckBudgets:\n  reviewWaveSeconds: 120\n",
        )
        .unwrap();
        let contract = checks_contract_from(parsed).unwrap();
        assert_eq!(contract.budgets.review_wave_ms(), Some(120_000));
    }

    #[test]
    fn transactional_mutation_refuses_malformed_and_preserves_unknown_content() {
        let temp = TempDir::new().unwrap();
        let path = crate::project_source::live_config_path(temp.path());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "checks: [").unwrap();
        let error = mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: temp.path(),
            },
            |settings| {
                settings.default_branch = Some("next".into());
                Ok(())
            },
        )
        .unwrap_err();
        assert!(matches!(error, ProjectConfigError::Parse { .. }));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "checks: [");

        let original = "# keep me\nfutureKey:\n  nested: true\ndefaultBranch: main\n";
        std::fs::write(&path, original).unwrap();
        mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: temp.path(),
            },
            |settings| {
                settings.default_branch = Some("next".into());
                Ok(())
            },
        )
        .unwrap();
        let rendered = std::fs::read_to_string(&path).unwrap();
        assert!(rendered.contains("# keep me"));
        assert!(rendered.contains("futureKey:\n  nested: true"));
        assert!(rendered.contains("defaultBranch: next"));
    }

    #[test]
    fn transactional_mutation_creates_noops_and_guards_large_deletions() {
        let temp = TempDir::new().unwrap();
        let path = crate::project_source::live_config_path(temp.path());
        mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: temp.path(),
            },
            |settings| {
                settings.default_branch = Some("main".into());
                Ok(())
            },
        )
        .unwrap();
        let created = std::fs::read(&path).unwrap();
        mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: temp.path(),
            },
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), created);

        let before = (0..30)
            .map(|index| format!("unknown{index}: {}\n", "x".repeat(40)))
            .collect::<String>()
            + "defaultBranch: main\n";
        std::fs::write(&path, &before).unwrap();
        let error = guard_destructive_change(&path, before.as_bytes(), b"defaultBranch: main\n")
            .unwrap_err();
        assert!(matches!(
            error,
            ProjectConfigError::DestructiveChange {
                before_lines: 31,
                after_lines: 1,
                ..
            }
        ));
    }

    #[test]
    fn resolve_default_branch_precedence() {
        let mut config = ProjectSettingsFile::default();
        // Stored column used when there is no config override.
        assert_eq!(resolve_default_branch(&config, Some("staging")), "staging");
        // Config override wins over the stored column.
        config.default_branch = Some("develop".to_string());
        assert_eq!(resolve_default_branch(&config, Some("staging")), "develop");
    }

    #[test]
    fn test_checks_parse_and_roundtrip() {
        let yaml = r#"
checks:
  frontend:
    command: vitest related {changedFiles}
    fullCommand: vitest run
    impact:
      - src/**
      - packages/ui/**
    policy: gate
    when: idle
    verdictEnvironment:
      - FEATURE_FLAG
      - SERVICE_TOKEN
    executor: build-slot
  typecheck:
    command: tsc --noEmit
"#;
        let settings: ProjectSettingsFile = serde_yaml::from_str(yaml).unwrap();
        let checks = settings.checks.as_ref().unwrap();
        let frontend = checks.get("frontend").unwrap();
        assert_eq!(frontend.command, "vitest related {changedFiles}");
        assert_eq!(frontend.full_command.as_deref(), Some("vitest run"));
        assert_eq!(frontend.policy, CheckPolicy::Gate);
        // `when: idle` is a legacy alias that deserializes to the merged Review
        // cadence (see `CheckWhen`).
        assert_eq!(frontend.when, CheckWhen::Review);
        assert_eq!(
            frontend.verdict_environment,
            vec!["FEATURE_FLAG".to_string(), "SERVICE_TOKEN".to_string()]
        );
        assert_eq!(
            frontend.impact.as_deref(),
            Some(&["src/**".to_string(), "packages/ui/**".to_string()][..])
        );

        let typecheck = checks.get("typecheck").unwrap();
        assert_eq!(typecheck.command, "tsc --noEmit");

        let serialized = serde_yaml::to_string(&settings).unwrap();
        let reparsed: ProjectSettingsFile = serde_yaml::from_str(&serialized).unwrap();
        assert_eq!(reparsed.checks, settings.checks);
    }

    #[test]
    fn pin_bumps_parse_round_trip_and_refuse_unknown_keys() {
        let yaml = r#"
pinBumps:
  codex:
    pin: tools/codex-pin.json
    frozen: [integration]
    checks: [codex-pin, codex-contract]
    platforms: [linux, macos]
"#;
        let (settings, legacy) = parse_project_settings(yaml).unwrap();
        assert!(!legacy);
        let bumps = settings.pin_bumps.as_ref().unwrap();
        assert_eq!(
            bumps.get("codex"),
            Some(&PinBumpSpec {
                pin: "tools/codex-pin.json".to_string(),
                frozen: vec!["integration".to_string()],
                checks: vec!["codex-pin".to_string(), "codex-contract".to_string()],
                platforms: vec!["linux".to_string(), "macos".to_string()],
            })
        );
        let serialized = serde_yaml::to_string(&settings).unwrap();
        let (reparsed, _) = parse_project_settings(&serialized).unwrap();
        assert_eq!(reparsed.pin_bumps, settings.pin_bumps);
    }

    const APPROVED_BUMP: &str = r#"
approvedCommands:
  bump:
    label: Bump Cairn's version
    consequence: >-
      Sets {version} in package.json and lands that one commit.
    params:
      version:
        type: releaseVersion
        current: {path: package.json, jsonKey: version}
    command: bun run bumpver --files-only {version}
    executor: {requiredToolchains: [bun, rust]}
    timeout: 600
    lands:
      paths: [package.json, changelog/**]
      message: "Bump version to {version}"
    then: rebuild
"#;

    #[test]
    fn approved_commands_parse_and_round_trip() {
        let (settings, _) = parse_project_settings(APPROVED_BUMP).unwrap();
        let commands = settings.approved_commands.as_ref().unwrap();
        assert_eq!(
            commands.get("bump"),
            Some(&ApprovedCommandSpec {
                label: "Bump Cairn's version".into(),
                consequence: "Sets {version} in package.json and lands that one commit.".into(),
                params: BTreeMap::from([(
                    "version".to_string(),
                    ApprovedCommandParam::ReleaseVersion {
                        current: VersionSource {
                            path: "package.json".into(),
                            json_key: "version".into(),
                        },
                    },
                )]),
                command: "bun run bumpver --files-only {version}".into(),
                executor: Some(ApprovedCommandExecutor {
                    required_toolchains: vec!["bun".into(), "rust".into()],
                }),
                timeout: Some(600),
                lands: Some(ApprovedCommandLands {
                    paths: vec!["package.json".into(), "changelog/**".into()],
                    message: "Bump version to {version}".into(),
                }),
                then: Some(ThenList(vec![ApprovedCommandThen::Rebuild])),
                action: None,
            })
        );
        let serialized = serde_yaml::to_string(&settings).unwrap();
        assert!(serialized.contains("approvedCommands:"), "{serialized}");
        let (reparsed, _) = parse_project_settings(&serialized).unwrap();
        assert_eq!(reparsed.approved_commands, settings.approved_commands);
    }

    #[test]
    fn approved_command_placeholders_are_ordered_and_deduplicated() {
        assert_eq!(
            ApprovedCommandSpec::placeholders("{b} then {a}, again {b}"),
            ["b", "a"]
        );
        assert_eq!(ApprovedCommandSpec::placeholders("{a} and {open"), ["a"]);
    }

    #[test]
    fn approved_commands_refuse_bad_declarations_naming_the_command() {
        let cases: &[(&str, &str, &str)] = &[
            (
                "    timeout: 600\n",
                "    timeout: 600\n    retries: 2\n",
                "retries",
            ),
            (
                "    then: rebuild\n",
                "    then: rebuild\n    timeout2: 1\n",
                "timeout2",
            ),
            ("{version}\"", "{versoin}\"", "versoin"),
            (
                "command: bun run bumpver --files-only {version}",
                "command: bun run x {version",
                "never closes",
            ),
            ("    timeout: 600\n", "    timeout: 21601\n", "ceiling"),
            ("    timeout: 600\n", "    timeout: 0\n", "positive"),
            ("[package.json, changelog/**]", "[../outside]", ".."),
            ("[package.json, changelog/**]", "[/etc/passwd]", "absolute"),
            ("[package.json, changelog/**]", "[\"src/[ab\"]", "unclosed"),
            ("{path: package.json,", "{path: /package.json,", "absolute"),
            ("jsonKey: version", "jsonKey: \" \"", "jsonKey"),
        ];
        for (from, to, expected) in cases {
            assert!(APPROVED_BUMP.contains(from), "fixture lacks {from}");
            let yaml = APPROVED_BUMP.replacen(from, to, 1);
            let error = parse_project_settings(&yaml).unwrap_err();
            assert!(error.contains(expected), "{to}: {error}");
        }

        let without_lands = APPROVED_BUMP
            .replacen("    lands:\n      paths: [package.json, changelog/**]\n      message: \"Bump version to {version}\"\n", "", 1);
        let error = parse_project_settings(&without_lands).unwrap_err();
        assert!(error.contains("approvedCommands.bump"), "{error}");
        assert!(error.contains("`then`"), "{error}");

        let bad_name = APPROVED_BUMP.replacen("  bump:", "  Bump_It:", 1);
        let error = parse_project_settings(&bad_name).unwrap_err();
        assert!(error.contains("approvedCommands.Bump_It"), "{error}");

        let choice = APPROVED_BUMP.replacen(
            "        type: releaseVersion\n        current: {path: package.json, jsonKey: version}\n",
            "        type: choice\n        values: [patch, \"minor version\"]\n",
            1,
        );
        let error = parse_project_settings(&choice).unwrap_err();
        assert!(
            error.contains("approvedCommands.bump: params.version"),
            "{error}"
        );
        assert!(error.contains("minor version"), "{error}");

        let empty_choice = APPROVED_BUMP.replacen(
            "        type: releaseVersion\n        current: {path: package.json, jsonKey: version}\n",
            "        type: choice\n        values: []\n",
            1,
        );
        assert!(parse_project_settings(&empty_choice).is_err());

        let good_choice = choice.replacen("\"minor version\"", "minor", 1);
        parse_project_settings(&good_choice).unwrap();
    }

    const PUBLISH_THEN: &str =
        "    then: [rebuild, {publish: {kind: desktopRelease, version: \"{version}\"}}]\n";

    #[test]
    fn then_takes_one_value_or_a_list_and_a_single_rebuild_encodes_as_before() {
        let bump = |yaml: &str| {
            parse_project_settings(yaml)
                .unwrap()
                .0
                .approved_commands
                .unwrap()
                .remove("bump")
                .unwrap()
        };
        let single = bump(APPROVED_BUMP);
        // The declaration digest is taken over this encoding, so a `then`
        // that stays `rebuild` keeps every digest already on the default
        // branch.
        let encoded = serde_json::to_value(&single).unwrap();
        assert_eq!(encoded["then"], serde_json::json!("rebuild"));
        assert!(encoded.get("action").is_none(), "{encoded}");

        let listed = bump(&APPROVED_BUMP.replacen("    then: rebuild\n", PUBLISH_THEN, 1));
        assert_eq!(
            listed.then,
            Some(ThenList(vec![
                ApprovedCommandThen::Rebuild,
                ApprovedCommandThen::Publish(ApprovedCommandPublish {
                    kind: "desktopRelease".into(),
                    version: "{version}".into(),
                    rehearsal: false,
                    channel: None,
                }),
            ]))
        );
        let serialized = serde_yaml::to_string(&listed).unwrap();
        let reparsed: ApprovedCommandSpec = serde_yaml::from_str(&serialized).unwrap();
        assert_eq!(reparsed, listed);
        assert_eq!(
            bump(&APPROVED_BUMP.replacen("    then: rebuild\n", "    then: [rebuild]\n", 1)).then,
            single.then
        );

        for (then, expected) in [
            ("    then: []\n", "empty list"),
            ("    then: [rebuild, rebuild]\n", "`rebuild` twice"),
            ("    then: deploy\n", "`then` is `rebuild`"),
            (
                "    then: [{publish: {kind: executor, version: \"{version}\"}}]\n",
                "then[0].publish.kind` must be desktopRelease",
            ),
            (
                "    then: [{publish: {kind: desktopRelease, version: \"{tag}\"}}]\n",
                "`{tag}`, which is not a declared param",
            ),
            (
                "    then: [{publish: {kind: desktopRelease, version: \"{version}\"}}, {publish: {kind: desktopRelease, version: \"{version}\"}}]\n",
                "publishes desktopRelease twice",
            ),
        ] {
            let error = parse_project_settings(&APPROVED_BUMP.replacen("    then: rebuild\n", then, 1))
                .unwrap_err();
            assert!(error.contains("approvedCommands.bump"), "{then}: {error}");
            assert!(error.contains(expected), "{then}: {error}");
        }
    }

    const APPROVED_RELEASE: &str = r#"
approvedCommands:
  release:
    label: Publish Cairn's release
    consequence: Publishes Cairn {version} publicly.
    params:
      version:
        type: choice
        values: ["0.14.1"]
    action: {publish: {kind: desktopRelease, version: "{version}"}}
"#;

    #[test]
    fn an_action_runs_no_command_and_refuses_what_only_a_command_takes() {
        let (settings, _) = parse_project_settings(APPROVED_RELEASE).unwrap();
        let release = settings
            .approved_commands
            .unwrap()
            .remove("release")
            .unwrap();
        assert_eq!(
            release.action,
            Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
                kind: "desktopRelease".into(),
                version: "{version}".into(),
                rehearsal: false,
                channel: None,
            }))
        );
        assert!(release.command.is_empty());
        let encoded = serde_json::to_value(&release).unwrap();
        assert!(encoded.get("command").is_none());
        // Absent, the flag is absent from the encoding the declaration
        // digest is taken over, so every digest already declared still holds.
        assert_eq!(
            encoded["action"],
            serde_json::json!({"publish": {"kind": "desktopRelease", "version": "{version}"}})
        );

        let rehearsal = parse_project_settings(&APPROVED_RELEASE.replacen(
            "version: \"{version}\"",
            "version: \"{version}\", rehearsal: true",
            1,
        ))
        .unwrap()
        .0
        .approved_commands
        .unwrap()
        .remove("release")
        .unwrap();
        let Some(ApprovedCommandAction::Publish(publish)) = &rehearsal.action else {
            panic!("{rehearsal:?}");
        };
        assert!(publish.rehearsal);
        assert_eq!(
            serde_json::to_value(&rehearsal).unwrap()["action"]["publish"]["rehearsal"],
            true
        );

        let with = |extra: &str| {
            APPROVED_RELEASE.replacen("    action:", &format!("{extra}    action:"), 1)
        };
        for (yaml, expected) in [
            (with("    command: bun run release\n"), "takes no `command`"),
            (
                with("    lands: {paths: [package.json], message: x}\n"),
                "takes no `lands`",
            ),
            (
                with("    executor: {requiredToolchains: [bun]}\n"),
                "takes no `executor`",
            ),
            (
                with("    command: x\n    executor: {requiredToolchains: [bun]}\n"),
                "takes no `command`, `executor`",
            ),
            (with("    then: rebuild\n"), "`then` follows a landing"),
            (
                APPROVED_RELEASE.replacen("kind: desktopRelease", "kind: toolPin", 1),
                "`action.publish.kind` must be desktopRelease",
            ),
            (
                APPROVED_RELEASE.replacen(
                    "    action: {publish: {kind: desktopRelease, version: \"{version}\"}}\n",
                    "",
                    1,
                ),
                "declare a `command` or an `action`",
            ),
        ] {
            let error = parse_project_settings(&yaml).unwrap_err();
            assert!(
                error.contains("approvedCommands.release"),
                "{yaml}: {error}"
            );
            assert!(error.contains(expected), "{yaml}: {error}");
        }
    }

    /// A dev release publishes the approved main snapshot at its derived dev
    /// version: only an `action` takes `channel: dev`, and only at `main`.
    #[test]
    fn a_dev_channel_action_publishes_main_and_nothing_else() {
        let dev =
            APPROVED_RELEASE.replacen("version: \"{version}\"", "channel: dev, version: main", 1);
        let release = parse_project_settings(&dev)
            .unwrap()
            .0
            .approved_commands
            .unwrap()
            .remove("release")
            .unwrap();
        let Some(ApprovedCommandAction::Publish(publish)) = release.action else {
            panic!("a publish action");
        };
        assert_eq!(publish.channel.as_deref(), Some("dev"));
        assert_eq!(publish.version, REHEARSE_MAIN);
        let rehearsal = APPROVED_RELEASE.replacen(
            "version: \"{version}\"",
            "channel: dev, version: main, rehearsal: true",
            1,
        );
        assert!(parse_project_settings(&rehearsal).is_ok());
        for (yaml, expected) in [
            (
                APPROVED_RELEASE.replacen(
                    "version: \"{version}\"",
                    "channel: dev, version: \"{version}\"",
                    1,
                ),
                "must be `main`",
            ),
            (
                APPROVED_RELEASE.replacen(
                    "version: \"{version}\"",
                    "channel: nightly, version: main",
                    1,
                ),
                "must be stable or dev",
            ),
        ] {
            let error = parse_project_settings(&yaml).unwrap_err();
            assert!(error.contains(expected), "{yaml}: {error}");
        }
    }

    /// `version: main` rehearses the approved main snapshot, so only a
    /// rehearsal `action` may declare it.
    #[test]
    fn only_a_rehearsal_action_may_rehearse_main() {
        let main_rehearsal = APPROVED_RELEASE.replacen(
            "version: \"{version}\"",
            "version: main, rehearsal: true",
            1,
        );
        let release = parse_project_settings(&main_rehearsal)
            .unwrap()
            .0
            .approved_commands
            .unwrap()
            .remove("release")
            .unwrap();
        assert_eq!(
            release.action,
            Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
                kind: "desktopRelease".into(),
                version: REHEARSE_MAIN.into(),
                rehearsal: true,
                channel: None,
            }))
        );

        let live_main = APPROVED_RELEASE.replacen("version: \"{version}\"", "version: main", 1);
        let error = parse_project_settings(&live_main).unwrap_err();
        assert!(
            error.contains("`action.publish.version` is `main`")
                && error.contains("requires `rehearsal: true`"),
            "{error}"
        );

        for then in [
            "    then: [{publish: {kind: desktopRelease, version: main, rehearsal: true}}]\n",
            "    then: [{publish: {kind: desktopRelease, version: main}}]\n",
        ] {
            let error =
                parse_project_settings(&APPROVED_BUMP.replacen("    then: rebuild\n", then, 1))
                    .unwrap_err();
            assert!(
                error.contains("`then[0].publish.version` is `main`")
                    && error.contains("only a rehearsal `action` takes"),
                "{then}: {error}"
            );
        }
    }

    /// Cairn's own `bump` declaration parses and chains into a rebuild and the
    /// desktop release; `release` and `rehearse-release` start it directly,
    /// and `publish.desktop` declares every target. Read at runtime and
    /// skipped when absent: the public mirror carries no `.cairn/`.
    #[test]
    fn the_repository_config_declares_the_bump_command() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.cairn/config.yaml");
        let Ok(repository) = std::fs::read_to_string(&path) else {
            return;
        };
        let (settings, _) = parse_project_settings(&repository).unwrap();
        let bump = settings
            .approved_commands
            .as_ref()
            .and_then(|commands| commands.get("bump"))
            .expect("the repository config declares approvedCommands.bump");
        let release = |rehearsal| ApprovedCommandPublish {
            kind: "desktopRelease".into(),
            version: "{version}".into(),
            rehearsal,
            channel: None,
        };
        let then = &bump.then.as_ref().expect("bump chains its follow-ons").0;
        assert!(then.contains(&ApprovedCommandThen::Rebuild), "{then:?}");
        assert!(
            then.contains(&ApprovedCommandThen::Publish(release(false))),
            "{then:?}"
        );
        assert!(bump.lands.is_some());
        assert!(matches!(
            bump.params.get("version"),
            Some(ApprovedCommandParam::ReleaseVersion { .. })
        ));
        let commands = settings.approved_commands.as_ref().unwrap();
        for (name, rehearsal) in [("release", false), ("rehearse-release", true)] {
            let command = commands.get(name).unwrap_or_else(|| {
                panic!("the repository config declares approvedCommands.{name}")
            });
            assert_eq!(
                command.action,
                Some(ApprovedCommandAction::Publish(release(rehearsal))),
                "{name}"
            );
        }
        let desktop = settings
            .publish
            .as_ref()
            .and_then(|publish| publish.desktop.as_ref())
            .expect("the repository config declares publish.desktop");
        assert_eq!(
            desktop.targets,
            BTreeMap::from([
                ("aarch64-apple-darwin".to_string(), DesktopBuilder::Fleet),
                (
                    "x86_64-unknown-linux-gnu".to_string(),
                    DesktopBuilder::Fleet
                ),
                (
                    "x86_64-pc-windows-msvc".to_string(),
                    DesktopBuilder::GithubActions
                ),
            ])
        );
        assert!(desktop.notify.is_some());
    }

    /// An install's regenerations run in declaration order, and the notices'
    /// fingerprint digests the workspace-hack manifest, so the hack's rule
    /// comes first. Skipped where the public mirror carries no `.cairn/`.
    #[test]
    fn the_repository_config_regenerates_the_workspace_hack_before_the_notices() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.cairn/config.yaml");
        let Ok(repository) = std::fs::read_to_string(&path) else {
            return;
        };
        let (settings, _) = parse_project_settings(&repository).unwrap();
        let rules = landing_from(&settings).regenerate;
        let position = |path: &str| {
            rules
                .iter()
                .position(|rule| rule.paths.iter().any(|glob| glob == path))
                .unwrap_or_else(|| panic!("landing.regenerate declares {path}"))
        };
        let hack = position("src-tauri/os/cairn-workspace-hack/Cargo.toml");
        assert!(hack < position("web/src/pages/docs/third-party-inventory.json"));
        assert!(
            rules
                .iter()
                .all(|rule| rule.paths.iter().all(|glob| !glob.ends_with("Cargo.lock"))),
            "a lockfile is an input main moves, never a regenerable output"
        );
    }

    #[test]
    fn test_check_timeout_parses_and_round_trips() {
        // A per-check `timeout` (seconds) parses, defaults to `None` when absent,
        // and survives serialization. `timeout` has no `skip_serializing_if`
        // default guard, so a plain non-zero value round-trips faithfully.
        let yaml = r#"
checks:
  rust-full:
    command: bun run test:rust
    when: review
    timeout: 2400
  frontend:
    command: vitest run
"#;
        let settings: ProjectSettingsFile = serde_yaml::from_str(yaml).unwrap();
        let checks = settings.checks.as_ref().unwrap();
        assert_eq!(checks.get("rust-full").unwrap().timeout, Some(2400));

        // Round-trip: the configured timeout survives a serialize/parse cycle.
        let serialized = serde_yaml::to_string(&settings).unwrap();
        let reparsed: ProjectSettingsFile = serde_yaml::from_str(&serialized).unwrap();
        assert_eq!(reparsed.checks, settings.checks);
    }

    #[test]
    fn a_regenerate_rule_parses_whole_or_fails_the_file() {
        let declared = r#"
landing:
  regenerate:
  - paths:
    - packages/ui/src/uri-wasm/**
    regenerate: bun run build:uri-wasm
    check: bun run build:uri-wasm --check
    executor:
      requiredToolchains: [bun, rust]
    timeout: 900
    lane: uri-wasm
"#;
        let (settings, _) = parse_project_settings(declared).unwrap();
        let landing = landing_from(&settings);
        assert_eq!(
            landing.regenerate,
            vec![LandingRegenerateRule {
                paths: vec!["packages/ui/src/uri-wasm/**".into()],
                regenerate: "bun run build:uri-wasm".into(),
                check: "bun run build:uri-wasm --check".into(),
                executor: Some(cairn_common::executor_protocol::ExecutorSelector {
                    required_toolchains: vec!["bun".into(), "rust".into()],
                    ..Default::default()
                }),
                timeout: Some(900),
                lane: Some("uri-wasm".into()),
            }]
        );

        let blank_check =
            "landing:\n  regenerate:\n  - paths: [gen/**]\n    regenerate: make gen\n    check: ' '\n";
        parse_project_settings(blank_check).expect_err("a blank `check` is refused");

        let no_paths =
            "landing:\n  regenerate:\n  - paths: []\n    regenerate: make gen\n    check: make check\n";
        parse_project_settings(no_paths).expect_err("a rule covers something");
    }

    #[test]
    fn a_regenerate_rule_placed_outside_its_lanes_platforms_is_refused() {
        let config = |os: &str| {
            format!(
                r#"
checks:
  workspace-hack:
    command: bun run check:workspace-hack
    verdictPlatforms: [linux, macos]
landing:
  regenerate:
  - paths: [src-tauri/os/cairn-workspace-hack/Cargo.toml]
    regenerate: bun run workspace-hack:generate
    check: bun run check:workspace-hack
    executor:
      os: {os}
    lane: workspace-hack
"#
            )
        };
        let refused = parse_project_settings(&config("windows")).unwrap_err();
        assert!(
            refused.contains("landing.regenerate[0]")
                && refused.contains("`executor.os: windows`")
                && refused.contains("`workspace-hack`"),
            "{refused}"
        );
        parse_project_settings(&config("Linux")).expect("a platform the lane counts is accepted");
    }

    /// A fixture modelled on this repository's `.cairn/config.yaml`, not the
    /// file itself: the `landing-compile` check exactly as #4311 merged it,
    /// whose `when: landing` cadence this build does not have (the landing
    /// gate was removed), beside siblings of the other shapes (a `write`
    /// check, a `review` check, and one placed by an executor selector with
    /// `verdictPlatforms`). Carried inline because the public mirror
    /// `check:external-host` builds has no `.cairn/`.
    const CONFIG_WITH_LANDING_COMPILE: &str = r#"
setupCommands:
- bun install --frozen-lockfile
defaultBranch: main
checks:
  containment-inventory:
    command: bun run containment:inventory:check
    policy: advisory
    when: write
    impact:
    - src-tauri/os/cairn-common/src/executor_protocol.rs
    - docs/security/executor-containment.md
  licenses:
    command: bun run check:licenses
    when: review
    policy: advisory
    impact:
    - src-tauri/Cargo.lock
    - src-tauri/deny.toml
  invoke-admission:
    command: 'bun run test:rust -p cairn-transport --lib routes::invoke::admission::'
    executor:
      requiredToolchains:
      - bun
      - rust
    verdictPlatforms:
    - linux
    policy: advisory
    when: write
    impact:
    - src-tauri/cairn-transport/src/routes/invoke/**
  landing-compile:
    command: cargo check --manifest-path src-tauri/Cargo.toml --workspace --exclude cairn --tests --locked
    executor:
      requiredToolchains:
      - bun
      - rust
    verdictPlatforms:
    - linux
    when: landing
    budgetSeconds: 600
    timeout: 1800
    impact:
    - src-tauri/**
    - rust-toolchain*
    - .cairn/config.yaml
    - package.json
    - scripts/**
    - fixtures/**
    - test-fixtures/**
"#;

    #[test]
    fn a_check_with_a_cadence_this_build_lacks_is_set_aside_alone() {
        assert_only_landing_compile_set_aside(CONFIG_WITH_LANDING_COMPILE, 3);
    }

    /// The same proof over the live repository config, with `landing-compile`
    /// put back as #4311 merged it. Read at runtime and skipped when absent:
    /// the public mirror carries no `.cairn/`.
    #[test]
    fn the_repository_config_with_landing_compile_put_back_sets_aside_only_that_check() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.cairn/config.yaml");
        let Ok(repository) = std::fs::read_to_string(&path) else {
            return;
        };
        let fixture: serde_yaml::Value = serde_yaml::from_str(CONFIG_WITH_LANDING_COMPILE).unwrap();
        let landing_compile = fixture["checks"]["landing-compile"].clone();

        let mut document: serde_yaml::Value = serde_yaml::from_str(&repository).unwrap();
        let checks = document
            .get_mut("checks")
            .and_then(serde_yaml::Value::as_mapping_mut)
            .expect("the repository config declares checks");
        checks.remove("landing-compile");
        let others = checks.len();
        checks.insert("landing-compile".into(), landing_compile);

        assert_only_landing_compile_set_aside(&serde_yaml::to_string(&document).unwrap(), others);
    }

    /// `content` declares `landing-compile` beside `others` sibling checks.
    fn assert_only_landing_compile_set_aside(content: &str, others: usize) {
        let (settings, _) = parse_project_settings(content)
            .expect("one unknown cadence must not fail the project config");
        let unsupported = settings
            .unsupported_checks
            .get("landing-compile")
            .expect("landing-compile is listed as unsupported");
        assert_eq!(unsupported.field, "when");
        assert_eq!(unsupported.value, "landing");
        assert_eq!(settings.unsupported_checks.len(), 1);
        let checks = settings.checks.as_ref().unwrap();
        assert!(!checks.contains_key("landing-compile"));
        assert_eq!(checks.len(), others, "every other check is intact");

        let contract = checks_contract_from(settings).unwrap();
        assert_eq!(contract.checks.len(), others);
        assert!(contract.unsupported.contains_key("landing-compile"));
    }

    #[test]
    fn a_config_reads_as_what_failing_it_would_cost_the_project() {
        let read = |content: &str| read_project_config(Some(content.as_bytes()));
        assert_eq!(
            read_project_config(None),
            ProjectConfigReading::Readable {
                unsupported: BTreeMap::new()
            }
        );
        // Placement's own keys broken: every execution is refused.
        let ProjectConfigReading::Unreadable(placement) = read("setupCommands: 7\n") else {
            panic!("a setupCommands that is not a list cannot load placement");
        };
        assert_eq!(placement.cost, UnreadableConfigCost::EveryExecution);
        let ProjectConfigReading::Unreadable(yaml) = read("checks: [unterminated") else {
            panic!("a document that is not YAML cannot load placement");
        };
        assert_eq!(yaml.cost, UnreadableConfigCost::EveryExecution);
        // Placement loads, the settings do not.
        let ProjectConfigReading::Unreadable(settings) =
            read("checks:\n  frontend:\n    when: review\n")
        else {
            panic!("a check with no command fails the settings");
        };
        assert_eq!(settings.cost, UnreadableConfigCost::ChecksAndSettings);
    }

    #[test]
    fn landing_judges_only_what_the_branch_changed_against_the_target() {
        let vocabulary = CheckVocabulary::this_build();
        let with_landing = CONFIG_WITH_LANDING_COMPILE;
        let base = "checks:\n  frontend:\n    command: vitest run\n";
        let broken = "checks:\n  frontend:\n    when: review\n";
        let judge = |fork: &str, target: &str, head: &str| {
            judge_landing_config_under(
                Some(fork.as_bytes()),
                Some(target.as_bytes()),
                Some(head.as_bytes()),
                &vocabulary,
            )
        };

        // The #4311 shape: the branch declares a cadence this build lacks.
        let LandingConfigJudgement::NeedsNewerBuild(unsupported) = judge(base, base, with_landing)
        else {
            panic!("a landed check this build cannot run must be named");
        };
        assert_eq!(unsupported.keys().collect::<Vec<_>>(), ["landing-compile"]);
        assert_eq!(unsupported["landing-compile"].value, "landing");
        // A check the target already sets aside the same way is not news.
        assert_eq!(
            judge(base, with_landing, &format!("{with_landing}\n# edited\n")),
            LandingConfigJudgement::Unaffected
        );

        // A file that stops loading is refused, with what it would cost.
        let LandingConfigJudgement::Unreadable(unreadable) = judge(base, base, broken) else {
            panic!("a landed file that stops loading must be refused");
        };
        assert_eq!(unreadable.cost, UnreadableConfigCost::ChecksAndSettings);
        let LandingConfigJudgement::Unreadable(placement) =
            judge(base, base, "setupCommands: [unterminated")
        else {
            panic!("a landed file placement cannot read must be refused");
        };
        assert_eq!(placement.cost, UnreadableConfigCost::EveryExecution);

        // Positive evidence only: the target is already unreadable, or the
        // branch left the file as it found it.
        assert_eq!(
            judge(base, broken, broken),
            LandingConfigJudgement::Unaffected
        );
        assert_eq!(
            judge(broken, base, broken),
            LandingConfigJudgement::Unaffected
        );
        // Deleting the file lands the defaults, which every build reads.
        assert_eq!(
            judge_landing_config_under(
                Some(base.as_bytes()),
                Some(base.as_bytes()),
                None,
                &vocabulary
            ),
            LandingConfigJudgement::Unaffected
        );
    }

    #[test]
    fn a_settings_save_keeps_a_check_this_build_cannot_read() {
        let temp = TempDir::new().unwrap();
        let path = crate::project_source::live_config_path(temp.path());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            "checks:\n  # from a newer Cairn\n  future:\n    command: cargo check\n    when: nightly\n  frontend:\n    command: vitest run\n",
        )
        .unwrap();

        let (loaded, _) = load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        })
        .unwrap();
        assert!(loaded.unsupported_checks.contains_key("future"));
        // The settings editor saves the whole map of the checks it can show.
        mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: temp.path(),
            },
            |settings| {
                let mut checks = settings.checks.clone().unwrap();
                checks.get_mut("frontend").unwrap().policy = CheckPolicy::Gate;
                settings.checks = Some(checks);
                Ok(())
            },
        )
        .unwrap();

        let rendered = std::fs::read_to_string(&path).unwrap();
        assert!(rendered.contains("when: nightly"), "{rendered}");
        assert!(rendered.contains("# from a newer Cairn"), "{rendered}");
        let (reloaded, _) = load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        })
        .unwrap();
        assert_eq!(reloaded.unsupported_checks["future"].value, "nightly");
        assert_eq!(
            reloaded.checks.unwrap()["frontend"].policy,
            CheckPolicy::Gate
        );
    }

    const MERGE_QUEUE: &str = r#"
mergeQueue:
  barriers: [src-tauri/Cargo.lock, "src-tauri/.cargo/**"]
checks:
  typecheck:
    command: bunx tsc
    mergeQueue: { lane: fast }
  lint:
    command: bun run check:rust
    mergeQueue: { lane: heavy, selection: full }
  windows:
    command: cargo check
    executor: { os: windows }
    verdictPlatforms: [windows]
    mergeQueue:
      lane: heavy
      platform: { os: windows, paths: ["src-tauri/src/**"], cfg: true }
"#;

    #[test]
    fn merge_queue_declarations_parse_with_the_documented_defaults() {
        use cairn_domain::merge_queue::{BatchSizing, MergeQueueLaneRole};
        let (settings, _) = parse_project_settings(MERGE_QUEUE).unwrap();
        let queue = settings.merge_queue.unwrap();
        assert!(!queue.enabled);
        assert_eq!(queue.sizing, BatchSizing::default());
        assert_eq!(queue.breaker.rounds, 2);
        assert_eq!(queue.breaker.window.seconds(), Ok(1800));
        assert_eq!(queue.platform_wait.renotify.seconds(), Ok(1800));
        let checks = settings.checks.unwrap();
        let windows = checks["windows"].merge_queue.as_ref().unwrap();
        assert_eq!(windows.lane, MergeQueueLaneRole::Heavy);
        assert!(windows.platform.as_ref().unwrap().cfg);
        assert!(settings.unsupported_checks.is_empty());
    }

    #[test]
    fn merge_queue_declarations_refuse_what_could_not_run_as_written() {
        for (from, to, refusal) in [
            (
                "{ lane: fast }",
                "{ lane: fast, selection: full }",
                "`fast` lane cannot declare",
            ),
            (
                "{ lane: fast }",
                "{ lane: fast, platform: { os: linux, cfg: true } }",
                "cannot be a platform lane",
            ),
            (
                "executor: { os: windows }",
                "executor: { os: linux }",
                "must equal the check's `executor.os`",
            ),
            (
                "verdictPlatforms: [windows]",
                "verdictPlatforms: [linux]",
                "`verdictPlatforms`",
            ),
            (
                "{ os: windows, paths: [\"src-tauri/src/**\"], cfg: true }",
                "{ os: windows }",
                "declares no trigger",
            ),
            ("\"src-tauri/src/**\"", "\"src-tauri/[src\"", "unclosed"),
            (
                "mergeQueue:\n  barriers",
                "mergeQueue:\n  sizing: { initial: 9 }\n  barriers",
                "floor <= initial <= ceiling",
            ),
            (
                "mergeQueue:\n  barriers",
                "mergeQueue:\n  breaker: { window: 0m }\n  barriers",
                "not a positive duration",
            ),
            ("[src-tauri/Cargo.lock,", "[../Cargo.lock,", "climbs out"),
        ] {
            assert!(MERGE_QUEUE.contains(from), "{from}");
            let error = parse_project_settings(&MERGE_QUEUE.replacen(from, to, 1)).unwrap_err();
            assert!(error.contains(refusal), "{to}: {error}");
        }
    }

    /// A misspelt project `mergeQueue` key refuses the file, as an invalid
    /// value does, rather than loading its default.
    #[test]
    fn a_merge_queue_key_this_build_does_not_know_refuses_the_file() {
        for (to, key) in [
            (
                "mergeQueue:\n  coalesceWindw: 2m\n  barriers",
                "coalesceWindw",
            ),
            ("mergeQueue:\n  staleNotfy: 3\n  barriers", "staleNotfy"),
            (
                "mergeQueue:\n  sizing: { cieling: 6 }\n  barriers",
                "cieling",
            ),
            (
                "mergeQueue:\n  breaker: { windw: 30m }\n  barriers",
                "windw",
            ),
            (
                "mergeQueue:\n  platformWait: { renotfy: 30m }\n  barriers",
                "renotfy",
            ),
        ] {
            let content = MERGE_QUEUE.replacen("mergeQueue:\n  barriers", to, 1);
            assert_ne!(content, MERGE_QUEUE);
            let error = parse_project_settings(&content).unwrap_err();
            assert!(error.contains(key), "{key}: {error}");
        }
    }

    #[test]
    fn a_merge_queue_lane_this_build_cannot_read_sets_only_its_check_aside() {
        let content = MERGE_QUEUE.replace("{ lane: fast }", "{ lane: medium }");
        let (settings, _) = parse_project_settings(&content).unwrap();
        assert_eq!(settings.unsupported_checks["typecheck"].field, "mergeQueue");
        assert_eq!(settings.checks.unwrap().len(), 2);
    }

    #[test]
    fn a_main_only_check_needs_a_main_cadence_and_cannot_gate() {
        let main_only = "checks:\n  compile:\n    command: cargo check\n    when: main\n    \
                         mainCadence:\n      platforms: [windows]\n      notify: testing\n";
        let (settings, _) = parse_project_settings(main_only).expect("a main-only check parses");
        assert_eq!(settings.checks.unwrap()["compile"].when, CheckWhen::Main);

        let unrun = "checks:\n  compile:\n    command: cargo check\n    when: main\n";
        parse_project_settings(unrun).expect_err("nothing would run it");

        let gate = format!("{main_only}    policy: gate\n");
        parse_project_settings(&gate).expect_err("a gate needs a tip verdict");
    }

    #[test]
    fn main_impact_needs_a_main_cadence_inputs_to_add_to_and_valid_globs() {
        let check = "checks:\n  tests:\n    command: cargo test\n    impact: [src/**]\n    \
                     mainImpact: [docs/**]\n";
        let cadence = "    mainCadence:\n      platforms: [linux]\n      notify: testing\n";
        let (settings, _) =
            parse_project_settings(&format!("{check}{cadence}")).expect("mainImpact parses");
        assert_eq!(
            settings.checks.unwrap()["tests"].main_impact,
            vec!["docs/**"]
        );

        let error = parse_project_settings(check).expect_err("nothing would run on mainImpact");
        assert!(
            error.contains("`mainImpact` needs a `mainCadence`"),
            "{error}"
        );

        let unkeyed = format!(
            "checks:\n  tests:\n    command: cargo test\n    mainImpact: [docs/**]\n{cadence}"
        );
        let error = parse_project_settings(&unkeyed).expect_err("no inputs to add to");
        assert!(error.contains("needs `impact` or `scope`"), "{error}");

        for glob in ["''", "'../x/**'", "'docs/{a'"] {
            let bad = format!(
                "checks:\n  tests:\n    command: cargo test\n    impact: [src/**]\n    \
                 mainImpact: [{glob}]\n{cadence}"
            );
            let error = parse_project_settings(&bad).expect_err(glob);
            assert!(error.contains("mainImpact:"), "{glob}: {error}");
        }
    }

    #[test]
    fn a_handoff_check_parses_with_or_without_a_main_cadence_and_cannot_gate() {
        let handoff = "checks:\n  tests:\n    command: cargo test\n    when: handoff\n";
        let (settings, _) = parse_project_settings(handoff).expect("a handoff check parses");
        assert_eq!(settings.checks.unwrap()["tests"].when, CheckWhen::Handoff);

        let with_main =
            format!("{handoff}    mainCadence:\n      platforms: [linux]\n      notify: testing\n");
        parse_project_settings(&with_main).expect("a handoff check may also run on main");

        let gate = format!("{handoff}    policy: gate\n");
        parse_project_settings(&gate).expect_err("nothing gates before handoff");
    }

    #[test]
    fn load_checks_reads_without_migrating() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();
        // A legacy config (ciCommands) that `load_project_settings_read_only` would rewrite
        // and commit. `load_checks` must read the checks WITHOUT that side effect.
        let legacy =
            "ciCommands:\n  - npm test\nchecks:\n  frontend:\n    command: vitest run\n    when: write\n";
        let config_path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(&config_path, legacy).unwrap();
        trusted(project_path);

        let checks = load_checks(&ProjectConfigSource::InTree {
            checkout: project_path,
        })
        .expect("checks present");
        assert!(checks.contains_key("frontend"));
        assert_eq!(
            std::fs::read_to_string(&config_path).unwrap(),
            legacy,
            "load_checks must not rewrite the file"
        );
    }

    #[test]
    fn retired_symlink_populate_strategy_is_rejected_with_its_replacement_named() {
        // An empty list names no pattern, so there is nothing to migrate.
        let empty = "materialization:\n  populate:\n    copy: [\".env\"]\n    symlink: []\n";
        let (settings, _) = parse_project_settings(empty).unwrap();
        assert_eq!(settings.populate_config().copy, vec![".env"]);
    }

    #[test]
    fn test_legacy_copy_files_triggers_migration() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();

        // Write a legacy config with copyFiles
        let legacy_content = r#"setupCommands:
  - npm install
copyFiles:
  - .env
  - config/secrets.yaml
"#;
        let config_path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(&config_path, legacy_content).unwrap();

        // Migration runs only through the transaction boundary.
        let loaded = mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: project_path,
            },
            |settings| Ok(settings.clone()),
        )
        .unwrap();
        assert_eq!(loaded.setup_commands, Some(vec!["npm install".to_string()]));

        // Verify file was migrated (no copyFiles)
        let migrated_content = std::fs::read_to_string(&config_path).unwrap();
        assert!(!migrated_content.contains("copyFiles"));
    }

    #[test]
    fn test_file_save_and_load() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();

        let settings = ProjectSettingsFile {
            setup_commands: Some(vec!["cargo build".to_string()]),
            default_branch: Some("main".to_string()),
            ..Default::default()
        };

        save_project_settings(
            &ProjectConfigSource::InTree {
                checkout: project_path,
            },
            &settings,
        )
        .unwrap();

        let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
            checkout: project_path,
        });
        assert_eq!(loaded.setup_commands, settings.setup_commands);
        assert_eq!(loaded.default_branch, settings.default_branch);
    }

    fn git_init(path: &Path) {
        assert!(crate::env::git()
            .args(["init", "-b", "main", "-q"])
            .current_dir(path)
            .status()
            .unwrap()
            .success());
    }

    fn git_bare(path: &Path) {
        assert!(crate::env::git()
            .args(["init", "-b", "main", "--bare", "-q"])
            .current_dir(path)
            .status()
            .unwrap()
            .success());
    }

    fn git_set_origin(repo: &Path, origin: &Path) {
        assert!(crate::env::git()
            .args(["remote", "add", "origin"])
            .arg(origin)
            .current_dir(repo)
            .status()
            .unwrap()
            .success());
    }

    fn git_commit_count(path: &Path) -> usize {
        let out = crate::env::git()
            .args(["rev-list", "--count", "HEAD"])
            .current_dir(path)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse()
            .unwrap_or(0)
    }

    fn origin_has_branch(origin: &Path, branch: &str) -> bool {
        crate::env::git()
            .args(["rev-parse", "--verify", "--quiet"])
            .arg(format!("refs/heads/{branch}"))
            .current_dir(origin)
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    #[test]
    fn save_project_settings_refuses_versioned_project_without_commit_or_push() {
        let temp = TempDir::new().unwrap();
        let origin = temp.path().join("origin.git");
        std::fs::create_dir_all(&origin).unwrap();
        git_bare(&origin);
        let proj = temp.path().join("proj");
        std::fs::create_dir_all(&proj).unwrap();
        git_init(&proj);
        git_set_origin(&proj, &origin);
        std::fs::write(proj.join("unrelated.txt"), "dirty").unwrap();

        let settings = ProjectSettingsFile {
            setup_commands: Some(vec!["npm install".to_string()]),
            ..Default::default()
        };
        let before = git_status(&proj);
        let error =
            save_project_settings(&ProjectConfigSource::InTree { checkout: &proj }, &settings)
                .unwrap_err();
        assert!(error.contains("reviewed branch"), "{error}");
        assert_eq!(git_commit_count(&proj), 0);
        assert_eq!(git_status(&proj), before);
        assert!(!crate::project_source::live_config_path(&proj).exists());
        assert!(!origin_has_branch(&origin, "main"));
    }

    #[test]
    fn test_populate_config_save_and_load_roundtrip() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();

        let settings = ProjectSettingsFile {
            materialization: Some(MaterializationSettings {
                seed_ignored: None,
                populate: PopulateConfig {
                    copy: vec![".env".to_string(), ".env.*".to_string()],
                },
            }),
            ..Default::default()
        };

        save_project_settings(
            &ProjectConfigSource::InTree {
                checkout: project_path,
            },
            &settings,
        )
        .unwrap();

        let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
            checkout: project_path,
        });
        let config = loaded.populate_config();
        assert_eq!(config.copy, vec![".env", ".env.*"]);
    }

    #[test]
    fn test_legacy_seed_populate_config_is_ignored() {
        // The `seed` materialization-populate mechanism was removed (CAIRN-2622): the
        // clone source was a live dev-instance target dir and could capture a
        // torn snapshot; sccache is the canonical cross-worktree compile cache.
        // A pre-existing config that still carries a `seed:` block must keep
        // deserializing — the key is now an ignored unknown field, and the
        // surviving copy rules are honored.
        let raw = r#"
materialization:
  populate:
    copy:
      - ".env"
    seed:
      - from: "~/.warm/target"
        to: "src-tauri/target"
        exclude: ["*/incremental"]
"#;

        let settings: ProjectSettingsFile = serde_yaml::from_str(raw).unwrap();
        let config = settings.populate_config();
        assert_eq!(config.copy, vec![".env"]);
    }

    #[test]
    fn test_create_default_config_no_overwrite() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();

        // Create a custom config first
        let settings = ProjectSettingsFile {
            setup_commands: Some(vec!["custom".to_string()]),
            ..Default::default()
        };
        save_project_settings(
            &ProjectConfigSource::InTree {
                checkout: project_path,
            },
            &settings,
        )
        .unwrap();

        // Try to create default - should not overwrite
        create_default_project_config(project_path).unwrap();

        let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
            checkout: project_path,
        });
        assert_eq!(loaded.setup_commands, Some(vec!["custom".to_string()]));
    }

    #[test]
    fn test_reference_serde_git() {
        let yaml = r#"
references:
  - name: openpnp
    git: https://github.com/openpnp/openpnp.git
    description: OpenPnP source code
    branch: develop
  - name: local-specs
    path: ~/Documents/specs
    description: Hardware specifications
"#;
        let settings: ProjectSettingsFile = serde_yaml::from_str(yaml).unwrap();
        let references = settings.references.unwrap();
        assert_eq!(references.len(), 2);

        assert_eq!(references[0].name, "openpnp");
        assert_eq!(
            references[0].git.as_deref(),
            Some("https://github.com/openpnp/openpnp.git")
        );
        assert!(references[0].path.is_none());
        assert_eq!(references[0].branch.as_deref(), Some("develop"));

        assert_eq!(references[1].name, "local-specs");
        assert!(references[1].git.is_none());
        assert_eq!(references[1].path.as_deref(), Some("~/Documents/specs"));
        assert!(references[1].branch.is_none());
    }

    #[test]
    fn test_legacy_config_migration() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();

        // Write a legacy config with ciCommands and persistent field
        let legacy_content = r#"# Legacy config
ciCommands:
  - npm test
  - npm run build
setupCommands:
  - npm install
terminalCommands:
  - name: Dev Server
    command: npm run dev
    persistent: true
defaultBranch: main
"#;
        let config_path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(&config_path, legacy_content).unwrap();

        // Load should trigger migration
        let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
            checkout: project_path,
        });

        // Verify deprecated fields are gone
        assert_eq!(loaded.setup_commands, Some(vec!["npm install".to_string()]));
        assert_eq!(loaded.default_branch, Some("main".to_string()));
        let cmds = loaded.terminal_commands.unwrap();
        assert_eq!(cmds.len(), 1);
        assert_eq!(cmds[0].name, "Dev Server");
        assert_eq!(cmds[0].command, "npm run dev");

        assert_eq!(
            std::fs::read_to_string(&config_path).unwrap(),
            legacy_content,
            "read-only loading must not migrate legacy configuration"
        );
    }

    #[test]
    fn test_preset_fields_survive_legacy_parse() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();

        // Write a config with both legacy fields and preset overrides
        let content = r#"
setupCommands:
  - npm install
activeBackend: codex
backends:
  codex:
    lg:
      model: gpt-5.5
      options:
        reasoningEffort: high
"#;
        let config_path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(&config_path, content).unwrap();

        let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
            checkout: project_path,
        });

        // Preset fields must survive the legacy parse path
        assert_eq!(loaded.legacy_active_backend(), Some("codex"));
        let backends = loaded.backends.unwrap();
        assert!(backends.contains_key("codex"));
        assert_eq!(backends["codex"]["lg"].model.as_str(), "gpt-5.5");
    }

    #[test]
    fn terminal_commands_do_not_serialize_repository_filesystem_capabilities() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();
        let content = r#"
ciCommands:
  - npm test
terminalCommands:
  - name: Dev
    command: "bun dev:instance --seed empty"
    write:
      - "~/.aws"
"#;
        let config_path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(&config_path, content).unwrap();
        trusted(project_path);

        let loaded = load_terminal_commands(&ProjectConfigSource::InTree {
            checkout: project_path,
        });
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].name, "Dev");
        assert_eq!(loaded[0].command, "bun dev:instance --seed empty");
    }

    fn init_git_repo(path: &Path) {
        assert!(crate::env::git()
            .args(["init", "-b", "main", "-q"])
            .current_dir(path)
            .status()
            .unwrap()
            .success());
    }

    fn commit_all(repo: &Path, msg: &str) {
        crate::env::git()
            .args(["add", "-A"])
            .current_dir(repo)
            .status()
            .unwrap();
        crate::env::git()
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@local.invalid",
                "commit",
                "-q",
                "-m",
                msg,
            ])
            .current_dir(repo)
            .status()
            .unwrap();
    }

    fn git_status(path: &Path) -> String {
        let out = crate::env::git()
            .args(["status", "--porcelain"])
            .current_dir(path)
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    #[test]
    fn execution_policy_loads_setup_and_populate_without_rewriting() {
        let temp = TempDir::new().unwrap();
        let config_path = crate::project_source::live_config_path(temp.path());
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        let content = "ciCommands:\n  - old\nsetupCommands:\n  - bun install\nmaterialization:\n  populate:\n    copy: [.env, cache/]\n";
        std::fs::write(&config_path, content).unwrap();
        trusted(temp.path());

        let policy = load_execution_project_policy(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        })
        .unwrap();
        assert_eq!(policy.setup_commands, vec!["bun install"]);
        assert_eq!(policy.populate.copy, vec![".env", "cache/"]);
    }

    #[test]
    fn execution_policy_surfaces_a_retired_symlink_rule_instead_of_defaulting() {
        let temp = TempDir::new().unwrap();
        let config_path = crate::project_source::live_config_path(temp.path());
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        let content = "materialization:\n  populate:\n    symlink: [cache/]\n";
        std::fs::write(&config_path, content).unwrap();

        load_execution_project_policy(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        })
        .unwrap_err();
    }

    #[test]
    fn setup_command_hot_path_is_fallible_and_side_effect_free() {
        let temp = TempDir::new().unwrap();
        let config_path = crate::project_source::live_config_path(temp.path());
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(&config_path, "setupCommands: [unterminated").unwrap();
        assert!(load_setup_commands(&ProjectConfigSource::InTree {
            checkout: temp.path()
        })
        .is_err());
        trusted(temp.path());

        let legacy = "ciCommands:\n  - npm test\nsetupCommands:\n  - npm install\n";
        std::fs::write(&config_path, legacy).unwrap();
        assert_eq!(
            load_setup_commands(&ProjectConfigSource::InTree {
                checkout: temp.path()
            })
            .unwrap(),
            vec!["npm install".to_string()]
        );
    }

    #[test]
    fn legacy_config_migration_refuses_versioned_project_without_rewriting() {
        let temp = TempDir::new().unwrap();
        let project_path = temp.path();
        init_git_repo(project_path);

        let config_path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(
            &config_path,
            "ciCommands:\n  - npm test\nsetupCommands:\n  - npm install\n",
        )
        .unwrap();
        commit_all(project_path, "seed legacy config");

        let before = std::fs::read(&config_path).unwrap();
        let error = mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: project_path,
            },
            |settings| Ok(settings.clone()),
        )
        .unwrap_err();
        assert!(matches!(error, ProjectConfigError::Mutation { .. }));
        assert_eq!(std::fs::read(&config_path).unwrap(), before);
        assert_eq!(git_commit_count(project_path), 1);
        assert!(git_status(project_path).is_empty());
    }

    #[test]
    fn refused_transaction_preserves_staged_config_and_worktree() {
        let temp = TempDir::new().unwrap();
        let repo = temp.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        #[cfg(unix)]
        let repo = {
            let alias = temp.path().join("alias");
            std::os::unix::fs::symlink(&repo, &alias).unwrap();
            alias
        };
        let project_path = repo.as_path();
        init_git_repo(project_path);
        let config_path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
        std::fs::write(&config_path, "defaultBranch: main\n").unwrap();
        commit_all(project_path, "seed config");

        std::fs::write(&config_path, "defaultBranch: staged\n").unwrap();
        assert!(crate::env::git()
            .args(["add", "--", ".cairn/config.yaml"])
            .current_dir(project_path)
            .status()
            .unwrap()
            .success());
        std::fs::write(&config_path, "defaultBranch: worktree\n").unwrap();

        let before = git_status(project_path);
        let error = mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: project_path,
            },
            |settings| {
                settings.default_branch = Some("app".to_string());
                Ok(())
            },
        )
        .unwrap_err();
        assert!(matches!(error, ProjectConfigError::Mutation { .. }));
        assert_eq!(git_commit_count(project_path), 1);
        assert_eq!(git_status(project_path), before);

        let staged = crate::env::git()
            .args(["show", ":.cairn/config.yaml"])
            .current_dir(project_path)
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&staged.stdout),
            "defaultBranch: staged\n"
        );
        let committed = crate::env::git()
            .args(["show", "HEAD:.cairn/config.yaml"])
            .current_dir(project_path)
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&committed.stdout),
            "defaultBranch: main\n"
        );
        assert_eq!(
            std::fs::read_to_string(config_path).unwrap(),
            "defaultBranch: worktree\n"
        );
    }

    // === A project's tier overrides converted to a `models` overlay ===

    fn workspace() -> crate::settings::LegacyGrid {
        crate::settings::SettingsFile::default().legacy_grid()
    }

    fn installed() -> Vec<String> {
        vec!["claude".to_string(), "codex".to_string()]
    }

    fn lg_of(models: &crate::allotment::ModelsConfig) -> Vec<String> {
        models
            .expand(
                &[crate::allotment::AllotmentEntry::Pool("lg".into())],
                &crate::allotment::unplaced,
            )
            .unwrap()
            .candidates
            .iter()
            .map(|candidate| crate::allotment::model_ref(&candidate.model))
            .collect()
    }

    fn write_project_config(project_path: &Path, content: &str) -> PathBuf {
        let path = crate::project_source::live_config_path(project_path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, content).unwrap();
        path
    }

    /// The workspace's pools with the project's overlay laid over them are
    /// the project's own grid converted: its replaced cell is in, the cell it
    /// replaced is off the ladder.
    #[test]
    fn a_project_cell_override_becomes_an_overlay_that_replaces_the_cell() {
        let file: ProjectSettingsFile = serde_yaml::from_str(
            "backends:\n  codex:\n    lg: {model: gpt-5.5, options: {reasoningEffort: high}}\n",
        )
        .unwrap();
        let (overlay, _) = convert_project_tiers(&file, &workspace(), &installed()).unwrap();
        let mut effective = crate::settings::convert_settings_tiers(
            &crate::settings::SettingsFile::default(),
            &installed(),
        )
        .models;
        effective.overlay(&overlay);
        assert_eq!(lg_of(&effective), ["claude/opus", "codex/gpt-5.5"]);
        assert!(overlay.pools.is_empty());
        assert_eq!(overlay.default_models, None);
    }

    #[test]
    fn a_project_that_overrides_nothing_converts_to_nothing() {
        let file: ProjectSettingsFile = serde_yaml::from_str("defaultBranch: main\n").unwrap();
        assert!(convert_project_tiers(&file, &workspace(), &installed()).is_none());
        // A default alone moves no model: every installed cell is a candidate.
        let file: ProjectSettingsFile = serde_yaml::from_str("activeBackend: codex\n").unwrap();
        let (overlay, notes) = convert_project_tiers(&file, &workspace(), &installed()).unwrap();
        assert!(overlay.is_empty(), "{overlay:?}");
        assert!(
            notes
                .iter()
                .any(|note| note.starts_with("lg defaulted to codex")),
            "{notes:?}"
        );
    }

    /// A save of other project settings leaves the retired tier keys exactly
    /// as the user wrote them: they still convert in memory on every read, and
    /// dropping them on save would lose the project's model choices.
    #[test]
    fn a_project_save_keeps_its_retired_tier_keys() {
        let temp = TempDir::new().unwrap();
        let path = write_project_config(
            temp.path(),
            "# project\ndefaultBranch: main\ntierDefaults: {lg: codex}\nbackends:\n  codex:\n    lg: {model: gpt-5.5}\n",
        );
        mutate_project_settings(
            &ProjectConfigSource::InTree {
                checkout: temp.path(),
            },
            |settings| {
                settings.default_branch = Some("develop".to_string());
                Ok(())
            },
        )
        .unwrap();
        let written = std::fs::read_to_string(&path).unwrap();
        assert!(written.contains("defaultBranch: develop"), "{written}");
        assert!(written.contains("tierDefaults: {lg: codex}"), "{written}");
        assert!(written.contains("model: gpt-5.5"), "{written}");
        assert!(!written.contains("models:"), "{written}");
        let file = load_project_settings_read_only(&ProjectConfigSource::InTree {
            checkout: temp.path(),
        });
        assert!(file.has_tier_grid());
        assert!(convert_project_tiers(&file, &workspace(), &installed()).is_some());
    }
}

#[cfg(test)]
mod preview_policy_tests {
    use super::*;

    #[test]
    fn preview_impact_can_only_narrow_served_roots() {
        for pattern in [
            "web/**",
            "**/*.tsx",
            "src*/**",
            "packages/uix/**",
            "{src,web}/**",
            "src/../web/**",
        ] {
            let yaml = format!("previews: {{required: {{impact: ['{pattern}']}}}}");
            let error = parse_project_settings(&yaml).unwrap_err();
            assert!(error.contains(pattern), "{error}");
            if pattern != "src/../web/**" {
                assert!(error.contains("src, packages/ui"), "{error}");
            }
        }
        for pattern in [
            "src",
            "packages/ui",
            "src/**",
            "src/components/*.tsx",
            "packages/ui/{src,styles}/**",
        ] {
            let yaml = format!("previews: {{required: {{impact: ['{pattern}']}}}}");
            parse_project_settings(&yaml).unwrap();
        }
        for yaml in ["{}", "previews: {}", "previews: {required: {impact: []}}"] {
            parse_project_settings(yaml).unwrap();
        }
    }
}
