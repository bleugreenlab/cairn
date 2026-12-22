//! Install-local operator request wire records. These records are not grants.
use crate::authorization::ActBinding;
use crate::identity::{AppearanceSnapshot, PrincipalRef, VerificationLevel};
use serde::{Deserialize, Serialize};

pub mod materiality;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestKind {
    Rebuild,
    LiftDrain,
    FencedCommand,
    /// The operator supplies a named secret on the card, typed or read from a
    /// host file by the desktop, and binds it to one consumer. Answered by its
    /// own supply path, never the generic accept: the generic path persists
    /// its payload immutably, and a value must reach no persisted record.
    SecretSlot,
    /// An act on a pull request a fork project contributes to its upstream
    /// repository: `adopt` starts a stewarding branch at the PR's fork tip,
    UpstreamContribution,
    /// An agent asks for a thread, top-level or child (tenet 1527). Filed
    /// only by appending to a thread collection, never through the generic
    /// filing; the thread exists only once the operator accepts.
    CreateThread,
    /// Cairn asks the operator before rebuilding the install's search index
    /// onto the schema this build serves. Filed by Cairn itself, never by an
    /// agent; ordinary search keeps answering from the current index until
    /// the accepted upgrade publishes its replacement.
    SearchUpgrade,
    /// An agent asks for a standing grant of reach (tenet 1531): a host it
    /// logs in to or a signed-in tool, under a label its holder's runs cite.
    /// Filing freezes the whole resolution (executor, widening, observed
    /// account, lifetime); acceptance mints exactly those rows.
    Grant,
    /// An agent asks for a durable bucket owned by its thread (tenet 1551).
    /// Filing freezes the thread, name, quota, retention and sensitivity; the
    /// bucket exists only once the operator accepts.
    CreateBucket,
    SettingsChange,
}
impl RequestKind {
    /// Every kind, in the order the affordance lists them.
    pub const ALL: [RequestKind; 10] = [
        Self::Rebuild,
        Self::LiftDrain,
        Self::FencedCommand,
        Self::SecretSlot,
        Self::UpstreamContribution,
        Self::CreateThread,
        Self::SearchUpgrade,
        Self::Grant,
        Self::CreateBucket,
        Self::SettingsChange,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rebuild => "rebuild",
            Self::LiftDrain => "lift_drain",
            Self::FencedCommand => "fenced_command",
            Self::SecretSlot => "secret_slot",
            Self::UpstreamContribution => "upstream_contribution",
            Self::CreateThread => "create_thread",
            Self::SearchUpgrade => "search_upgrade",
            Self::Grant => "grant",
            Self::CreateBucket => "create_bucket",
            Self::SettingsChange => "settings_change",
        }
    }

    /// Whether Cairn files this kind itself, with no agent run behind it.
    /// Such a request's one contribution names no run, and its outcome is
    /// delivered to nobody: the card is the whole conversation.
    pub const fn filed_by_cairn(self) -> bool {
        matches!(self, Self::SearchUpgrade)
    }

    /// The assurance an acceptance of this kind must carry. The kind's code
    /// sets it, never the asker; the registry's definitions and storage's
    /// chained-acceptance check both read it here.
    pub const fn verification_floor(self) -> VerificationLevel {
        match self {
            Self::CreateThread
            | Self::SearchUpgrade
            | Self::CreateBucket
            | Self::SettingsChange => VerificationLevel::OperatorCredential,
            Self::Rebuild
            | Self::LiftDrain
            | Self::FencedCommand
            | Self::SecretSlot
            | Self::UpstreamContribution
            | Self::Grant => VerificationLevel::LocalUserVerification,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestState {
    Open,
    Accepted,
    Acting,
    Done,
    Failed,
    Declined,
    Withdrawn,
}
impl RequestState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Accepted => "accepted",
            Self::Acting => "acting",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Declined => "declined",
            Self::Withdrawn => "withdrawn",
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct RequestRequirements {
    #[serde(default)]
    pub commits: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileOperatorRequest {
    pub kind: RequestKind,
    /// A string for the kinds whose target is one address or version, and an
    /// object for a kind that declares a structured target
    /// ([`FencedCommandTarget`]). The kind parses it; nothing else reads it.
    #[serde(default)]
    pub target: Option<serde_json::Value>,
    /// `upstream_contribution` only: which act is asked. An agent files
    /// `update` and nothing else; `adopt` is filed by Cairn when an execution
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub act: Option<ContributionAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draft: Option<ContributionDraft>,
    pub rationale: String,
    #[serde(default)]
    pub waiting: Vec<String>,
    #[serde(default)]
    pub requirements: RequestRequirements,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionDraft {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestContribution {
    pub id: String,
    pub request_id: String,
    pub origin_uri: String,
    pub run_id: String,
    pub principal: PrincipalRef,
    /// The filing run's own home (its node, task, or thread): where this
    /// contribution's outcome wakes the filer.
    pub wake_destination: String,
    /// The owning thread, or the issue when it has none. Told passively when
    /// the request is filed and when it settles, and woken in the filer's
    /// place when the filer is gone by then.
    #[serde(default)]
    pub owner_uri: String,
    /// The filer's call holds for the outcome (a waiting filing), so the
    /// outcome reaches it as that call's result and never as a separate wake.
    #[serde(default)]
    pub answered_by_call: bool,
    pub rationale: String,
    pub waiting: Vec<String>,
    pub requirements: RequestRequirements,
    pub minimum_target: Option<String>,
    pub normalized_target: serde_json::Value,
    pub active: bool,
    pub satisfied_by_attempt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub withdrawal: Option<RequestWithdrawal>,
    pub created_at: i64,
    /// The appearance of an operator who filed this contribution with no run
    /// ([`operator_filer`]); `None` for a run's filing and for Cairn's own.
    /// Attribution for the card and the audit trail, never authority:
    /// acceptance verifies its own operator. Its name is unique in the
    /// workspace so that every reader spells it, whatever its binding is
    /// called: `source_structure` and the request store's own test pin where.
    #[serde(
        rename = "appearance",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub filer_appearance: Option<AppearanceSnapshot>,
}

/// The credential the desktop app presents on its operator invokes, as an
/// appearance's verification names it.
pub const DESKTOP_OPERATOR_CREDENTIAL_REF: &str = "desktop_operator_credential";

/// The credential every local process on a no-JWT install can present. It
/// attributes a call and never carries operator authority.
pub const RUNNER_SESSION_CREDENTIAL_REF: &str = "runner_session_token";

/// Whether `appearance` may stand as the filer of a contribution that names no
/// run: verified, direct, attributed to `principal`, and either this install's
/// machine over the desktop operator credential or a person over an
/// authenticated operator transport. The runner session token never
/// qualifies. Core checks it where the transport hands the operator over, and
/// storage checks it again at admission.
pub fn operator_filer(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), &'static str> {
    use crate::identity::{AppearanceTransport, VerificationStatus};

    appearance
        .validate()
        .map_err(|_| "the filing operator's appearance is invalid")?;
    let evidence = appearance.evidence();
    let credential = evidence
        .verification
        .credential_ref()
        .map(|credential| credential.as_str());
    if appearance.principal() != principal
        || evidence.verification.status() != VerificationStatus::Verified
        || !appearance.delegation().is_empty()
        || appearance.terminal_represented().is_some()
        || credential == Some(RUNNER_SESSION_CREDENTIAL_REF)
    {
        return Err("an operator filing needs a verified, direct operator appearance");
    }
    let desktop = matches!(principal, PrincipalRef::Machine { .. })
        && evidence.transport == AppearanceTransport::AuthenticatedDesktop
        && credential == Some(DESKTOP_OPERATOR_CREDENTIAL_REF);
    let signed_in = matches!(principal, PrincipalRef::Human { .. })
        && evidence.transport == AppearanceTransport::AuthenticatedOperator;
    if !(desktop || signed_in) {
        return Err(
            "an operator filing comes from the desktop operator credential or a signed-in owner or admin",
        );
    }
    Ok(())
}

/// The origin of a request the operator files from Settings → Storage: the
/// workspace settings document, which opens Settings.
pub const STORAGE_SETTINGS_ORIGIN: &str = "cairn://settings";

/// The rationale every Settings → Storage filing carries, byte for byte.
pub const STORAGE_SETTINGS_RATIONALE: &str = "Requested from Settings → Storage";

/// Whether `c` was filed by the operator from Settings → Storage: the Settings
/// origin, no run, and a verified operator appearance. The origin alone never
/// decides it.
pub fn is_settings_contribution(c: &RequestContribution) -> bool {
    c.origin_uri == STORAGE_SETTINGS_ORIGIN
        && c.run_id.is_empty()
        && c.filer_appearance
            .as_ref()
            .is_some_and(|appearance| operator_filer(&c.principal, appearance).is_ok())
}

/// Whether two run ids name the same run. A blank id names no run, so it
/// matches nothing, itself included.
pub fn same_run(a: &str, b: &str) -> bool {
    !a.trim().is_empty() && !b.trim().is_empty() && a == b
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestWithdrawal {
    pub withdrawer_uri: String,
    pub withdrawer_home: Option<String>,
    pub reason: Option<String>,
    pub at: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestFacts {
    pub version: i64,
    pub schema_version: u32,
    pub revision: i64,
    pub observed_at: i64,
    pub document: serde_json::Value,
    /// Why the request cannot be accepted as of this version, and what would
    /// make it acceptable again. An unavailable version keeps the last
    /// available document, so the card still shows the act.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainAcceptance {
    pub executor_id: String,
    pub drain_key: String,
    pub owner: String,
    /// The operator entry's own record generation.
    pub generation: u64,
    /// The machine's retained monotonic revision when the operator accepted.
    /// Distinct from `generation`: any other owner's change advances it, so an
    /// acceptance cannot silently apply to a drain set it never displayed.
    pub machine_revision: u64,
}
/// What an agent supplies when it asks the operator to run one command outside
/// its path fence. The commit, the executor's stable identity and the resolved
/// working directory are Cairn's to fix at filing, never the agent's.
///
/// The agent files these keys flat beside `kind` and `rationale`; the filing
/// path lifts them into this record before it is parsed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FencedCommandTarget {
    /// The executor's public name, as `cairn://executors` lists it. Omitted,
    /// the act runs on the operator's desktop machine.
    #[serde(default)]
    pub executor: Option<String>,
    /// The exact bytes run under `/bin/bash -c`. Shown to the operator in full.
    pub command: String,
    /// Relative to the repository root; must stay inside the checkout.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Milliseconds, like a `run` item's; default and ceiling are the run
    /// batch ceiling.
    #[serde(default)]
    pub timeout: Option<u64>,
    /// `"none"` to run with no sandbox profile at all, for a tool that refuses
    /// inside any (Apple's `log`, `ps`, `sudo`, `tccutil`). Omitted, the act
    /// runs under the operator credential floor, and Cairn reruns it once with
    /// none when its output shows such a refusal.
    #[serde(default)]
    pub sandbox: Option<FencedCommandSandbox>,
}

/// How a run request asks to be confined, when it asks for anything but the
/// default credential floor. One value: no profile at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FencedCommandSandbox {
    #[serde(rename = "none")]
    Unsandboxed,
}

/// What an agent supplies to ask for a project-declared approved command
/// (`approvedCommands` in `.cairn/config.yaml`) by name. The command text, the
/// commit it is read from and what it lands are the declaration's, read at the
/// default branch's tip, never the agent's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredCommandTarget {
    /// The declared command's name, e.g. `bump`.
    pub declared: String,
    /// One value per declared param, by name.
    #[serde(default)]
    pub params: std::collections::BTreeMap<String, String>,
    /// The executor's public name. Omitted, Cairn picks the one online
    /// executor whose credential floor and toolchains fit, and refuses when
    /// there is not exactly one.
    #[serde(default)]
    pub executor: Option<String>,
}

/// A declared command as one acceptance binds it: the declaration it was
/// expanded from (by commit and digest), every param as asked and as resolved,
/// and what the act lands and chains.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredAct {
    pub name: String,
    pub label: String,
    /// The declaration's consequence with every param filled in.
    pub consequence: String,
    pub params: Vec<DeclaredParam>,
    /// The default branch's tip the declaration was read from.
    pub defined_by_commit: String,
    /// SHA-256 of the declaration's canonical JSON encoding. Re-read at the
    /// tip at every recheck: a changed declaration is a different act.
    pub declaration_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lands: Option<DeclaredLands>,
    /// What follows the landing under the same acceptance, in order. Each
    /// element is its own chain, independent of the others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub then: Option<ThenList<DeclaredThen>>,
    /// A declaration whose body is a project action rather than a command:
    /// nothing runs on a machine, and acceptance calls the action directly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<DeclaredPublish>,
}

/// One element of a declared act's `then`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeclaredThen {
    /// Rebuild and reinstall the desktop app at exactly the landed commit.
    Rebuild,
    /// Start the project's publication of this kind at the landed commit.
    Publish(DeclaredPublish),
}

impl DeclaredThen {
    pub fn chain_kind(&self) -> ChainKind {
        match self {
            Self::Rebuild => ChainKind::Rebuild,
            Self::Publish(_) => ChainKind::Publication,
        }
    }
}

/// A project publication a declared act starts, its version resolved from the
/// act's params (`0.14.1`, never `{version}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredPublish {
    /// The publication kind; only `desktopRelease` is declared today.
    pub kind: String,
    pub version: String,
    /// A shadow-mode rehearsal that publishes nothing. Omitted when false, so
    /// acts frozen before the flag existed encode as they did.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rehearsal: bool,
    /// `dev` for a desktop release of the approved main snapshot to the dev
    /// channel. Omitted for stable, so earlier acts encode as they did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    /// The concrete version a dev release publishes (`X.Y.Z-dev.N`), derived
    /// from the snapshot when the act is frozen, so the card the operator
    /// accepts names the release it starts. Omitted for every other action.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_version: Option<String>,
}

/// A `then` as configuration and frozen acts write it: one value or a list.
/// A single element encodes as the bare value, so an act that chains only a
/// rebuild encodes byte-for-byte as it did before `then` became a list, and
/// the declaration digests and act trailers already on the default branch
/// still match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThenList<T>(pub Vec<T>);

impl<T: Serialize> Serialize for ThenList<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0.as_slice() {
            [one] => one.serialize(serializer),
            many => many.serialize(serializer),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for ThenList<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr<T> {
            Many(Vec<T>),
            One(T),
        }
        match Repr::deserialize(deserializer).map_err(|_| {
            serde::de::Error::custom(
                "`then` is `rebuild` or `{publish: {kind, version}}`, or a list of them",
            )
        })? {
            Repr::Many(many) => Ok(Self(many)),
            Repr::One(one) => Ok(Self(vec![one])),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredParam {
    pub name: String,
    /// As the filing asked, e.g. `sm`.
    pub requested: String,
    /// The literal substituted into the command, e.g. `0.13.9`.
    pub resolved: String,
    /// For a release version: where the current version was read, and what it
    /// read at `defined_by_commit`. A `lands` act refuses when the tip no
    /// longer reads this value, and its sealed tree must read `resolved`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<DeclaredVersionRead>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredVersionRead {
    pub path: String,
    pub json_key: String,
    pub value: String,
}

/// The one commit a declared command lands on the default branch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeclaredLands {
    /// The repo-relative globs every sealed path must match.
    pub paths: Vec<String>,
    /// The commit's subject, params filled in.
    pub message: String,
}

/// The act a `fenced_command` request names, frozen at filing. It is stored as
/// the request's canonical target and is the coalescing identity: two filings
/// join only when every field is equal, the requesting node included, because
/// the act brings that node's `$TMPDIR` current and writes it back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FencedCommandAct {
    pub executor_id: String,
    pub device_id: String,
    pub project_id: String,
    /// The branch whose head `commit` was when the request was filed.
    pub branch: String,
    pub commit: String,
    /// Repository-relative and normalized; empty for the repository root.
    pub cwd: String,
    pub command: String,
    pub timeout_ms: u64,
    /// The requesting node's home URI: whose scratch the act carries. A
    /// declared act carries none; the node is the filer's attribution.
    pub node: String,
    /// Present when the act is a project-declared approved command. Omitted
    /// when absent, so a raw act encodes byte-for-byte as it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declaration: Option<DeclaredAct>,
    /// Present when the filing asked to run with no sandbox. Omitted when
    /// absent, so a floored act encodes byte-for-byte as it did, and the
    /// choice is part of what an acceptance binds and what coalesces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<FencedCommandSandbox>,
}

/// The executor's credential floor as measured when the operator accepted.
/// Containment is measured at executor start and replayed, so the act is bound
/// to this exact measurement and connection. At the press the server may bind
/// the measurement standing then in place of the one the card showed, since
/// none of these fields is printed and the verdict is unchanged
/// (`materiality`). After acceptance any of them moving before the claim is a
/// fresh acceptance, never a silent retarget, within one runner boot. Across
/// a restart that interrupted an act no machine was sent, the runner re-binds
/// it by a recorded carry (`CarriedFrom`, `rebound`), never silently at claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutorFloorWitness {
    pub connection_generation: u64,
    pub executor_build_id: String,
    pub boot_generation: String,
    /// The `OperatorCredentialRead` observation's invalidation fingerprint.
    pub floor_fingerprint: String,
    pub floor_measured_at_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FencedCommandAcceptance {
    pub act: FencedCommandAct,
    pub witness: ExecutorFloorWitness,
    /// The head of the requesting node's `$TMPDIR` scratch at the press, or
    /// `None` when that node has none or it is empty. The act brings the
    /// scratch current and runs whatever it holds, which the card cannot show,
    /// so a change after acceptance refuses before anything runs.
    #[serde(default)]
    pub scratch_head: Option<String>,
}

/// The thread a `create_thread` request asks for, frozen at filing and stored
/// as the request's canonical target, so the act binding names every field
/// and acceptance creates exactly what the card showed. Ids are the stable
/// identities a birth revalidates; `project_key` and `parent_home` are the
/// address the card displayed, which must still stand at birth.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadAct {
    pub project_id: String,
    pub project_key: String,
    /// The parent thread's id; absent for a top-level thread.
    pub parent_thread_id: Option<String>,
    /// The parent's home as the card showed it; absent for a top-level thread.
    pub parent_home: Option<String>,
    /// The new thread's own name (its leaf segment).
    pub name: String,
    /// The whole charter (the thread's jurisdiction), exactly as filed.
    pub charter: String,
    pub definition: Option<String>,
    /// The resolved model the thread is seated on; absent for the default.
    pub model: Option<CreateThreadModel>,
    /// The first message, delivered once the thread exists.
    pub opening: Option<CreateThreadOpening>,
    /// The standing thread that asked, when a thread's session (or a task it
    /// spawned) asked: it must still be open when the thread is born.
    pub requester_thread_id: Option<String>,
}

impl CreateThreadAct {
    /// The new thread's home: `name`, or `parent/name` for a child.
    pub fn home(&self) -> String {
        match &self.parent_home {
            Some(parent) => format!("{parent}/{}", self.name),
            None => self.name.clone(),
        }
    }

    /// The key of the one live request a thread address may have: the
    /// project, the parent (or top level) and the name, by stable id.
    pub fn address_key(&self) -> String {
        format!(
            "create_thread:{}:{}:{}",
            self.project_id,
            self.parent_thread_id.as_deref().unwrap_or("-"),
            self.name
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadModel {
    pub backend: String,
    pub model: String,
}

/// The opening message as filed, with the sender it is attributed to: the
/// requesting run, so it reads as the agent's message, never the operator's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadOpening {
    pub content: String,
    pub sender_run_id: Option<String>,
    pub sender_name: String,
}

/// A `create_thread` card: the [`ActorFacts::document`] its component
/// publishes, which is the frozen act and nothing that moves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateThreadFacts {
    pub act: CreateThreadAct,
}

/// The bucket a `create_bucket` request asks for, frozen at filing and stored
/// as the request's canonical target, so acceptance creates exactly what the
/// card showed. The bucket is owned by `thread_id`, never by the thread's
/// name; `thread_home` is the address the card displayed. The requester's
/// principal and appearance are frozen with the act and become the bucket's
/// creator attribution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateBucketAct {
    pub project_id: String,
    pub project_key: String,
    pub thread_id: String,
    pub thread_home: String,
    pub name: crate::buckets::BucketName,
    pub max_bytes: u64,
    pub retention: crate::buckets::RetentionPolicy,
    pub sensitivity: crate::buckets::Sensitivity,
    pub lineage: Option<String>,
    pub requester_principal: PrincipalRef,
    pub requester_appearance: AppearanceSnapshot,
}

impl CreateBucketAct {
    /// The key of the one live request a bucket name may have, by the owning
    /// thread's stable id.
    pub fn address_key(&self) -> String {
        format!("bucket:{}:{}", self.thread_id, self.name.as_str())
    }

    /// The act's own invariants, which filing and acceptance both check.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_bytes == 0 || self.max_bytes > crate::buckets::MAX_BUCKET_BYTES {
            return Err("a bucket's quota is more than 0 bytes and at most 1 TiB".into());
        }
        self.retention.validate()?;
        if self
            .lineage
            .as_ref()
            .is_some_and(|lineage| lineage.len() > crate::buckets::MAX_LINEAGE_BYTES)
        {
            return Err(format!(
                "a lineage note is at most {} bytes",
                crate::buckets::MAX_LINEAGE_BYTES
            ));
        }
        if self.project_id.trim().is_empty()
            || self.thread_id.trim().is_empty()
            || self.thread_home.trim().is_empty()
        {
            return Err("a bucket act names its project and owning thread".into());
        }
        Ok(())
    }
}

/// A `create_bucket` card: the frozen act and nothing that moves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateBucketFacts {
    pub act: CreateBucketAct,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettingsChangeFacts {
    pub section: cairn_uri::SettingsSection,
    pub value: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diff: Vec<SettingsValueChange>,
    pub from_digest: String,
    pub summary: String,
    pub rationale: Option<String>,
    pub proposer: PrincipalRef,
    pub edited_by_operator: bool,
    pub floor: VerificationLevel,
    pub revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettingsValueChange {
    pub path: Vec<String>,
    pub from: serde_json::Value,
    pub to: serde_json::Value,
    pub kind: SettingsValueChangeKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SettingsValueChangeKind {
    Added,
    Changed,
    Removed,
}

pub fn settings_draft_digest(target: &str) -> crate::authorization::ActDigest {
    crate::authorization::ActDigest::of(RequestKind::SettingsChange.as_str(), |encoder| {
        encoder.field("target", target);
    })
}

pub fn document_settings_draft(section: cairn_uri::SettingsSection) -> bool {
    use cairn_uri::SettingsSection::*;
    matches!(
        section,
        BugReports
            | ExternalReplies
            | MaxConcurrentExecutions
            | MaxPacedExecutions
            | Updates
            | DefaultRecipe
            | DecisionModel
            | ImageModel
            | SpeechModel
            | EmbeddingModel
            | Models
            | OpenrouterRouting
            | RouteCallsViaOpenRouter
    )
}

/// The facts a `grant` card shows: the frozen act and the lines derived from
/// it, in the order the card prints them (the lifetime first).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantFacts {
    pub act: crate::standing_grant::GrantAct,
    pub headline: String,
    pub lifetime_line: String,
    pub reach_lines: Vec<String>,
}

impl GrantFacts {
    pub fn of(act: crate::standing_grant::GrantAct) -> Self {
        Self {
            headline: act.headline(),
            lifetime_line: act.lifetime_line(),
            reach_lines: act.reach_lines(),
            act,
        }
    }
}

/// A `search_upgrade` card: the [`ActorFacts::document`] its consumer
/// publishes. The target is the search generation the upgrade builds, as the
/// running build names it, and the whole of what an acceptance binds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchUpgradeFacts {
    pub target: String,
}

/// The facts a request kind's runner component publishes for its card, stored
/// whole as the request's facts document: the card's own fields under
/// `document`, beside the trusted inputs an acceptance freezes. Every reader of
/// a stored facts document, the desktop's Touch ID prompt included, reads it
/// through this type.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActorFacts {
    pub document: serde_json::Value,
    pub running_version: Option<String>,
    pub main_commit: Option<String>,
    pub candidate_commit: Option<String>,
    pub base_commit: Option<String>,
    pub policy_project_id: Option<String>,
    pub drain: Option<DrainAcceptance>,
    /// The act and executor witness a `fenced_command` card would accept.
    #[serde(default)]
    pub fenced_command: Option<FencedCommandAcceptance>,
    /// The refs and commits an `upstream_contribution` card would accept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution: Option<UpstreamContributionAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution_open: Option<UpstreamContributionOpen>,
}

/// Which act an `upstream_contribution` request asks the operator for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContributionAct {
    /// Start this round's stewarding branch at the PR's fork tip, with merge
    /// catch-up in force. Acts only inside Cairn.
    Adopt,
    /// Fast-forward the PR's head branch on origin to the job's head.
    Update,
    Open,
    Comment,
}

impl ContributionAct {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Adopt => "adopt",
            Self::Update => "update",
            Self::Open => "open",
            Self::Comment => "comment",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplyKind {
    ReviewComment,
    IssueComment,
    Review,
}

impl ReplyKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReviewComment => "review_comment",
            Self::IssueComment => "issue_comment",
            Self::Review => "review",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReplyTarget {
    pub kind: ReplyKind,
    pub id: i64,
}

impl ReplyTarget {
    pub fn key(&self) -> String {
        format!("{}:{}", self.kind.as_str(), self.id)
    }
}

impl std::str::FromStr for ContributionAct {
    type Err = String;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "adopt" => Ok(Self::Adopt),
            "update" => Ok(Self::Update),
            "open" => Ok(Self::Open),
            "comment" => Ok(Self::Comment),
            other => Err(format!(
                "upstream_contribution has no act `{other}`; the acts are adopt, update, open and comment"
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpstreamContributionOpen {
    pub upstream_full_name: String,
    pub base_ref: String,
    pub base_sha: String,
    pub origin_repository: String,
    pub head_branch: String,
    pub head_sha: String,
    pub head_tree: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_ref_before: Option<String>,
    pub title: String,
    pub title_sha256: String,
    pub draft: bool,
    pub github_account_id: i64,
    pub github_login: String,
    pub review_verdict_uri: String,
    pub check_observations: Vec<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub contribution_check_observations: std::collections::BTreeMap<String, Option<String>>,
    pub authorship: ContributionAuthorship,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<StackBinding>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StackChoice {
    Stack,
    Wait,
}

impl StackChoice {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stack => "stack",
            Self::Wait => "wait",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "stack" => Ok(Self::Stack),
            "wait" => Ok(Self::Wait),
            other => Err(format!(
                "`{other}` is not a stacking choice; the choices are stack and wait"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DependencyEvidence {
    Conflict,
    Pending,
    Verified,
    Refuted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum DependencyStanding {
    Open,
    Moved { head: String },
    Merged,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StackBinding {
    pub depends_on: i64,
    pub dependency_head: String,
    pub review_last: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice: Option<StackChoice>,
    pub evidence: DependencyEvidence,
    pub standing: DependencyStanding,
}

impl StackBinding {
    pub fn offers_choice(&self) -> bool {
        self.standing == DependencyStanding::Open
            && matches!(
                self.evidence,
                DependencyEvidence::Conflict
                    | DependencyEvidence::Pending
                    | DependencyEvidence::Verified
            )
    }

    pub fn stacks(&self) -> bool {
        self.offers_choice()
            && self.evidence != DependencyEvidence::Pending
            && self.choice == Some(StackChoice::Stack)
            && self.depends_on > 0
            && self.review_last > 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContributionAuthorship {
    pub body_sha256: String,
    pub segments: Vec<BodySegment>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BodySegment {
    pub part: SegmentPart,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<SegmentAuthor>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum SegmentPart {
    Field { name: String, required: bool },
    AgentPart,
    Disclosure,
    InReplyTo,
    DependsOn,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum SegmentAuthor {
    Supply { event_id: String },
    Contribution { id: String },
    Config { sha256: String },
}

/// Everything an `upstream_contribution` acceptance binds: the act, the pull
/// request, the ref on origin and the commits. The digest names each field,
/// so an acceptance authorises exactly this push or adoption and no other.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpstreamContributionAct {
    pub act: ContributionAct,
    /// `owner/name` of the upstream repository the PR is open on.
    pub upstream_full_name: String,
    pub pr_number: i64,
    /// `owner/name` of origin, the only repository an act ever writes to.
    pub origin_repository: String,
    /// The PR's head branch on origin, as a full ref (`refs/heads/<branch>`).
    pub head_ref: String,
    /// Origin's tip of `head_ref` as observed: for `update` the commit the
    /// push fast-forwards from, for `adopt` the commit the branch starts at.
    pub expected_old: String,
    /// `update` only: the commit pushed, and its tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_tree: Option<String>,
    /// `update` only: the exact refspec pushed (no `+`), applied only as a
    /// fast-forward from the accepted tip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refspec: Option<String>,
    /// `adopt` only: the head of the prior round's agent branch this round
    /// continues, when the fork tip is still the head Cairn last pushed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_branch_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<ContributionAuthorship>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<ReplyTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_account_id: Option<i64>,
}

impl ActorFacts {
    /// The card a `fenced_command` request's facts describe.
    pub fn fenced_command_facts(&self) -> Result<FencedCommandFacts, serde_json::Error> {
        FencedCommandFacts::deserialize(&self.document)
    }
}

/// A `fenced_command` card: the [`ActorFacts::document`] the runner publishes
/// for that kind, which the card renders and the Touch ID prompt quotes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandFacts {
    pub executor: FencedCommandExecutorFacts,
    pub commit: FencedCommandCommitFacts,
    /// Repository-relative; empty for the repository root.
    pub cwd: String,
    pub command: String,
    /// The shell that runs `command`, by name (`bash`). Facts observed before
    /// it was recorded read as empty and are re-observed on refresh.
    #[serde(default)]
    pub interpreter: String,
    /// The confinement the command runs under. Absent on facts observed
    /// before it was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<crate::wire_vocabulary::ProcessSandboxMode>,
    pub timeout_ms: u64,
    pub node: String,
    /// What a declared command does and can reach, in the operator's words.
    /// Absent on a raw command. Facts stored before it was dropped from raw
    /// cards still carry a sentence here, which the card does not show.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consequence: Option<String>,
    /// The declared command this card is, when it is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declaration: Option<DeclaredAct>,
    /// The command will run alone on its machine, and why, in the words the
    /// card and the filing reply print. Absent when it shares the machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alone: Option<FencedCommandAlone>,
    /// The `cairn://` read that covers this command (Cairn's logs, or this
    /// project's pull requests), when one does: the filing reply names it, and
    /// the harness measure counts requests that carry it. Derived from the
    /// frozen command, and never printed on the card.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_alternative: Option<String>,
}

/// Why a run request's command will hold its machine alone while it runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandAlone {
    pub reason: FencedCommandAloneReason,
    /// `Runs alone on local: ...`, naming the machine, what waits behind it
    /// and for how long at most.
    pub sentence: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FencedCommandAloneReason {
    /// Its text sets cargo's build jobs, which nothing can hold to a price.
    CommandSetsJobs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandExecutorFacts {
    pub name: String,
    pub os: String,
    pub executor_id: String,
    pub device_id: String,
    pub credential_floor: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandCommitFacts {
    pub id: String,
    pub branch: String,
    pub diff_uri: String,
}

/// The executor facts a `fenced_command` report carries. The executor is a
/// placement fact authenticated by enrolment, never a principal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandExecutorReport {
    pub executor_id: String,
    pub device_id: String,
    pub name: String,
    pub executor_build_id: String,
    pub connection_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
}

/// Exact accepted inputs could not be made available before shell spawn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HeldRunInputFailure {
    ScratchInUse,
    ScratchMissing,
    ScratchChanged,
    CommitUnavailable,
    TemporarySyncFailure,
}

/// What a `fenced_command` attempt reports, and what a waiting filer receives.
/// A command that ran and exited non-zero is still `ran: true`: the act was
/// performed and the command failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandReport {
    pub ran: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_run_reason: Option<HeldRunInputFailure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// The command's output as `run` shows an item's: stdout, then stderr after
    /// a `stderr:` line. Scrubbed, and kept whole up to the consumer's stored
    /// cap; past it, its head and tail with the omission marked.
    pub output: String,
    /// The output's whole size in bytes, before any of it was omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
    /// Which login-shell environment the command ran with, and the names of
    /// the variables passed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<crate::wire_vocabulary::OperatorEnvironment>,
    /// The confinement the command ran under, when it ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<crate::wire_vocabulary::ProcessSandboxMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<FencedCommandExecutorReport>,
    pub cell_request_id: String,
    pub cell_attempt_id: String,
    /// Why the act did not run, or what the scratch write-back said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// A `lands` act's commit, now on the default branch: sealed by this
    /// attempt, or adopted when an earlier attempt of the same act landed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub landed_commit: Option<String>,
    /// The commit this attempt sealed, when it sealed one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_commit: Option<String>,
    /// The default branch's tip the landed commit was sealed on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    /// The floored first attempt, when its output showed a sandbox refusal
    /// and Cairn ran the whole command again with no sandbox. The fields
    /// above are then that second attempt's: the one that counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_refusal: Option<FencedCommandRefusedAttempt>,
    /// What the run's own sandbox refused, as the executor recorded it: under
    /// the credential floor, a read of an operator credential. It cannot name
    /// a refusal made to another process the command handed work to.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sandbox_denials: Vec<crate::wire_vocabulary::SandboxDenialEvidence>,
    /// Why the executor ended the command, when it did rather than the
    /// command ending itself or reaching its timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<crate::wire_vocabulary::CommandStop>,
    /// How the executor's teardown ended the command, when it ended it (a
    /// stop or the timeout): the signals, the grace, and whether the tree
    /// was confirmed gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub teardown: Option<crate::wire_vocabulary::CommandTeardown>,
    /// When the attempt's command first spawned, by its executor's clock: the
    /// end of everything it waited on after the acceptance (the queue, its
    /// machine's preparation, any wait to run alone). For a rerun with no
    /// sandbox, the first run's spawn. Absent when no command started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<u64>,
}

/// A run request's first attempt, which a sandbox profile refused and Cairn
/// therefore ran again with no sandbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FencedCommandRefusedAttempt {
    /// The confinement it ran under: always the credential floor.
    pub sandbox: crate::wire_vocabulary::ProcessSandboxMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    pub refusal: crate::wire_vocabulary::ProfileRefusal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Its output, kept as a report's is: whole up to the stored cap, past it
    /// its head and tail.
    pub output: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
    pub cell_attempt_id: String,
    /// What its sandbox refused, as [`FencedCommandReport::sandbox_denials`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sandbox_denials: Vec<crate::wire_vocabulary::SandboxDenialEvidence>,
}

/// Mandatory, versioned authority inputs. No field is inferred from prose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestAcceptance {
    pub schema_version: u32,
    pub install_id: String,
    pub workspace_id: String,
    pub cohort_id: String,
    pub request_ids: Vec<String>,
    pub attempt_id: String,
    pub actor_id: String,
    pub kind: RequestKind,
    #[serde(deserialize_with = "required_option")]
    pub target: Option<String>,
    pub target_identity: String,
    pub binding: ActBinding,
    /// The facts version standing when the acceptance was written; the bound
    /// facts are the ones recomputed at the press.
    pub facts_version: i64,
    /// The version the operator's card showed, whenever the server bound facts
    /// other than the ones it showed (`rebound` says which). An immaterial
    /// difference publishes no version, so this can equal `facts_version`.
    /// Absent means the operator accepted exactly what stood, so every earlier
    /// acceptance encodes byte-for-byte as it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown_facts_version: Option<i64>,
    /// What the server bound past on the operator's behalf: each difference
    /// between the shown and the bound facts, every one of them immaterial
    /// or a printed label. The operator's attribution stays with the act; this
    /// is the server's rebind, recorded beside it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rebound: Vec<materiality::FactChange>,
    pub revision: i64,
    #[serde(deserialize_with = "required_option")]
    pub candidate_commit: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub base_commit: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub policy_project_id: Option<String>,
    #[serde(deserialize_with = "required_option")]
    pub drain: Option<DrainAcceptance>,
    /// Present exactly for `fenced_command`. Omitted when absent so every
    /// earlier kind's frozen acceptance encodes byte-for-byte as it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fenced_command: Option<FencedCommandAcceptance>,
    /// Present on an acceptance the primitive wrote because a verified parent
    /// act named this kind as its `then`. It is the acceptance's authority:
    /// the copied operator and appearance are attribution only, and storage
    /// re-verifies this provenance on every checked read. Omitted when absent,
    /// so every operator-written acceptance encodes byte-for-byte as it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chained_from: Option<ChainedFrom>,
    /// Present on an acceptance the runner wrote to continue one a restart
    /// interrupted before any machine was sent its act. Its authority is the
    /// root acceptance it names: the copied operator and appearance are
    /// attribution only, `accepted_at` is the root's, and storage re-verifies
    /// the root and the parent on every checked read. Omitted when absent, so
    /// every other acceptance encodes byte-for-byte as it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carried_from: Option<CarriedFrom>,
    /// Present exactly for `secret_slot`: what the supply stored and bound.
    /// Names and the binding only, never a value. Omitted when absent so every
    /// other kind's frozen acceptance encodes byte-for-byte as it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_slot: Option<SecretSlotAcceptance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution: Option<UpstreamContributionAct>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_contribution_open: Option<UpstreamContributionOpen>,
    pub operator: PrincipalRef,
    pub appearance: AppearanceSnapshot,
    pub accepted_at: i64,
}

/// Whether an appearance carries evidence admissible for a request acceptance.
/// Signed material is compared and settled by the request storage path; an
/// unrelated signature family can never substitute for a request projection.
pub fn appearance_meets_request_floor(
    appearance: &AppearanceSnapshot,
    floor: VerificationLevel,
) -> bool {
    use crate::identity::{AppearanceTransport, SignedCoverage, VerificationStatus};

    let evidence = appearance.evidence();
    let verification = &evidence.verification;
    verification.status() == VerificationStatus::Verified
        && verification
            .method()
            .level()
            .is_some_and(|level| level.satisfies(floor))
        && (floor == VerificationLevel::OperatorCredential
            || (evidence.transport == AppearanceTransport::AuthenticatedDesktop
                && verification.signed().is_none_or(|signed| {
                    matches!(signed.coverage(), SignedCoverage::MaterialProjection { .. })
                })))
}

impl RequestAcceptance {
    /// A chain inherits the evidence recorded on its parent, not the floor
    /// currently declared for the parent's kind.
    pub fn meets_chained_floor(&self, floor: VerificationLevel) -> bool {
        appearance_meets_request_floor(&self.appearance, floor)
    }
}

/// What a `secret_slot` supply stored and bound, frozen into its acceptance
/// and journal event. Non-secret by construction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretSlotAcceptance {
    pub slot_ref: String,
    pub scope: crate::secret_slot::SlotScope,
    pub name: String,
    pub fields: Vec<String>,
    pub consumer: crate::authorization::SlotConsumer,
    pub audience: Option<crate::secret_slot::HttpOrigin>,
    pub generation: u64,
    pub source: crate::secret_slot::SlotSource,
    pub grant_id: String,
}
/// The operator acceptance a chained acceptance derives from: the parent
/// attempt whose verified `Done` report named the commit, the journal event
/// that accepted it, and the binding digest that event froze.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChainedFrom {
    pub parent_attempt_id: String,
    pub parent_authorization_event_id: String,
    pub parent_binding_digest: String,
}

/// The acceptance a carried acceptance continues (tenet 1512). A runner
/// restart left the parent accepted, or claimed with no machine ever sent its
/// act; the new boot measured the facts again, found nothing the operator
/// reads had changed (`materiality::carries_after_acceptance`), and wrote the
/// carried acceptance bound to the facts measured now. The root is the
/// operator acceptance at the start of the chain: a carry of a carried
/// attempt names its own immediate parent and the same root, and a parent is
/// carried at most once, so one acceptance is consumed once along the chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CarriedFrom {
    pub parent_attempt_id: String,
    pub parent_authorization_event_id: String,
    pub parent_binding_digest: String,
    pub root_authorization_event_id: String,
    pub reason: CarryReason,
    /// When the runner carried it (seconds). Expiry is never measured from
    /// here: the acceptance's own `accepted_at` stays the root's.
    pub carried_at: i64,
}

/// Why the runner carried an acceptance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CarryReason {
    RunnerRestart,
}

/// Where one parent attempt's chain stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChainState {
    Pending,
    Accepted,
    Satisfied,
    Refused,
}

/// What one element of a parent's `then` chains into: a request of that kind,
/// or a project publication the chain starts itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChainKind {
    Rebuild,
    Publication,
}

impl ChainKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rebuild => "rebuild",
            Self::Publication => "publication",
        }
    }

    /// The request kind a chain of this kind files and accepts, if it files
    /// one; a publication chain files no request.
    pub fn request_kind(self) -> Option<RequestKind> {
        match self {
            Self::Rebuild => Some(RequestKind::Rebuild),
            Self::Publication => None,
        }
    }
}

/// What a request's read shows of a chain one of its attempts started: the
/// request it filed or the publication it started, and how the chain ended. A
/// read projection only; the authority stays with the chain row and the
/// chained acceptance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestChainLink {
    pub parent_attempt_id: String,
    /// The element of the parent's `then` this chain follows.
    #[serde(default)]
    pub ordinal: u32,
    pub kind: ChainKind,
    /// The commit the parent's verified report landed.
    pub commit: String,
    pub state: ChainState,
    pub deadline_unix_ms: i64,
    /// The chained request's `cairn://requests/{n}`, once it is filed.
    pub child_request_uri: Option<String>,
    /// The publication a publication chain started
    /// (`cairn://p/<project>/publish/<id>`).
    #[serde(default)]
    pub child_uri: Option<String>,
    pub refusal: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestAttemptOutcome {
    Done,
    Failed,
    RolledBack,
    Cancelled,
    Inconclusive,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestAttempt {
    pub id: String,
    pub authorization_event_id: String,
    pub acceptance: RequestAcceptance,
    pub state: RequestState,
    pub claim_id: Option<String>,
    pub outcome: Option<RequestAttemptOutcome>,
    pub report: Option<serde_json::Value>,
    pub updated_at: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorRequest {
    pub id: String,
    pub uri: String,
    pub workspace_id: String,
    pub cohort_id: String,
    pub member_request_ids: Vec<String>,
    pub kind: RequestKind,
    pub target: Option<String>,
    pub target_identity: String,
    pub coalescing_key: Option<String>,
    pub revision: i64,
    pub state: RequestState,
    pub created_at: i64,
    pub updated_at: i64,
    pub current_attempt: Option<String>,
    pub fulfilled_by_attempt: Option<String>,
    pub report: Option<serde_json::Value>,
    pub requesters: Vec<RequestContribution>,
    pub facts: Option<RequestFacts>,
    pub attempts: Vec<RequestAttempt>,
    /// The chains this request's attempts started, by parent attempt.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chains: Vec<RequestChainLink>,
    pub available: bool,
    pub unavailable_reason: Option<String>,
    /// What the kind's definition requires of an acceptance.
    pub verification_floor: VerificationLevel,
    /// The newest live headline the asking thread's project holds about this
    /// request, its origin, or the origin's issue. Supplied by the runner when
    /// it serves the request; absent when no thread wrote one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headline: Option<crate::headlines::HeadlineAbout>,
    /// Where an accepted or acting act stands, as its consumer names it now
    /// (a phase, never an estimate). Supplied by the runner when it serves
    /// the request and never stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<String>,
}
/// The answer to an acceptance or a supply that was not refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum AcceptOutcome {
    Accepted {
        request: OperatorRequest,
    },
    /// Something the operator must read again changed since the card was
    /// shown. Nothing was accepted; `request` carries the current facts.
    Changed {
        request: OperatorRequest,
        changes: Vec<materiality::FactChange>,
        summary: String,
    },
}

impl AcceptOutcome {
    pub fn request(&self) -> &OperatorRequest {
        match self {
            AcceptOutcome::Accepted { request } | AcceptOutcome::Changed { request, .. } => request,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct RequestFilter {
    pub status: Option<RequestState>,
    pub kind: Option<RequestKind>,
    pub requester: Option<String>,
    pub waiting: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FiledOperatorRequest {
    pub request: OperatorRequest,
    #[serde(default)]
    pub contribution_id: String,
    pub created: bool,
    /// The filer's origin, which tells its own contribution from those of the
    /// others already waiting on a joined request.
    #[serde(default)]
    pub origin_uri: String,
    /// Where the request's outcome wakes the filer.
    #[serde(default)]
    pub wake_destination: String,
    /// What the filing path read differently from how it was written (a
    /// rebuild requirement resolved to its full id), for the filer's reply.
    #[serde(skip)]
    pub adjustments: Vec<crate::adjustment::Adjustment>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestOutbox {
    pub id: String,
    pub request_id: String,
    pub kind: String,
    pub destination: Option<String>,
    pub payload: serde_json::Value,
    pub created_at: i64,
}

fn required_option<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(deserializer)
}
