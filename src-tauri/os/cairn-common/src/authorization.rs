//! Canonical authority scopes and journaled grants.
//!
//! One structural vocabulary underpins every authorization decision in Cairn:
//!
//! ```text
//! scope    = place + action
//! grant    = scope + principal + audience + lifetime + constraints + provenance
//! decision = policy(scope, ownership/context) + matching active grant
//! ```
//!
//! A scope says only **where** and **what operation**. It deliberately does not
//! say why an operation is dangerous, who may perform it, how long an approval
//! lasts, or what prompted the approval — those are policy and grant concerns,
//! and folding them into the scope name is what turns an authorization model
//! into an ad hoc IAM language. `Tool(ws, McpServer, "linear") + Write` is the
//! same scope whether it was approved once or standing, by whom, and why.
//!
//! # Layering
//!
//! Authorization is **not** runtime containment. The logical namespace fence
//! (`cairn_core::internal::authorization::fence`) owns concrete containment: a kernel
//! sandbox denial, a read of a sensitive host path, a write that escapes the
//! project namespace. Its `Once`/`Session` answers are containment exceptions
//! for a concrete path, not authority grants, and its `PermissionScope` is a
//! different concept from [`AuthorityLifetime`] here. A grant must never
//! pre-disable containment.
//!
//! # What v1 enforces
//!
//! Four places are wired to policy: [`AuthorityPlace::WorkspaceSettings`],
//! [`AuthorityPlace::Tool`] with [`ToolKind::McpServer`] at workspace scope,
//! [`AuthorityPlace::ExternalAccount`] with [`AuthorityAction::Write`], which
//! spending a subscription account's usage-reset credit reaches, and
//! [`AuthorityPlace::ExecutionQueue`], where a thread moves, parks or unparks
//! executions in its own slice of the shared queue (`Write`). The
//! remaining places and actions exist so the follow-on adapters named in
//! [`FOLLOW_ON_ADAPTERS`] normalize into this vocabulary rather than inventing
//! parallel names later; they carry no enforcement today.

use serde::{Deserialize, Serialize};

/// Version of the persisted grant encoding (scope, constraints, audience,
/// lifetime). A stored grant carrying any other version is refused rather than
/// best-effort parsed: an authorization record we cannot interpret exactly must
/// never be treated as an approval.
///
/// v2 added [`AuthorityConstraint::McpConfig`] and made it **required** for an
/// MCP tool mutation. Refusing v1 on load is the point rather than a cost: a v1
/// grant names a server without naming what runs under that name, so honouring
/// one would let a stale approval authorize an arbitrary command.
///
/// A new constraint variant does not bump it: the constraint enum is tagged
/// and denies unknown fields, so a build that predates a variant already
/// refuses a grant carrying one. [`AuthorityConstraint::ActingThread`] was
/// added that way. Bump only when an existing encoding changes meaning.
///
/// [`AuthorityConstraint::ExactAct`] did not bump it. What it changes is the
/// meaning of one lifetime, `Once`, so its floor lives in the matcher
/// ([`AuthorityGrant::check`]) rather than here: a version bump would also
/// refuse every standing grant, whose meaning is unchanged.
pub const AUTHORITY_MODEL_VERSION: u32 = 2;

/// Adapters that will consume this model, with the failure mode each catches.
/// Recorded here so the next agent extends the vocabulary instead of inventing
/// a second one. None of these are enforced in v1.
pub const FOLLOW_ON_ADAPTERS: &[(&str, &str)] = &[
    (
        "Executor + Enroll/Revoke/Write",
        "unapproved durable machine trust or identity rebinding",
    ),
    (
        "executor/project or credential audience expansion",
        "a trusted machine gains a broader data or host domain; placement and routine Run stay direct",
    ),
    ("ExternalAccount + Run", "operator identity misuse"),
    (
        "Resource + Write (irreversible, outside actor ownership)",
        "unrecoverable cross-boundary loss",
    ),
    (
        "HostPath + Read/Write",
        "containment escape; stays under the fence until a separately reviewed migration",
    ),
];

// ============================================================================
// Scope: place + action
// ============================================================================

/// The kind of tool a [`AuthorityPlace::Tool`] names. Closed on purpose: a new
/// tool kind is a deliberate vocabulary addition, not a free-form string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolKind {
    McpServer,
}

impl ToolKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ToolKind::McpServer => "mcp",
        }
    }
}

/// Where authority is exercised.
///
/// Every identity in a place derives from an actual resolved target — a
/// canonical settings section key, a normalized MCP server name, a resolved
/// device id — never from display text or an agent-authored string. Two
/// requests that touch the same thing must normalize to the same place, and two
/// requests that touch different things must not.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "place", rename_all = "snake_case")]
pub enum AuthorityPlace {
    /// The workspace as a whole.
    Workspace { workspace_id: String },
    /// One canonical section of the workspace settings document. The section is
    /// the settings key itself (`backends`, `keybinds`, …), so the place is as
    /// narrow as the thing actually being written.
    WorkspaceSettings {
        workspace_id: String,
        section: String,
    },
    /// One project.
    Project { project_id: String },
    /// One enrolled executor, identified by the runner that holds its
    /// enrollment plus the machine it names. `Write` here is selecting a
    /// machine service on it, always bound to its exact act
    /// ([`AuthorityRequest::requires_act_binding`]); enrollment and revocation
    /// are not wired yet.
    Executor {
        runner_device_id: String,
        executor_id: String,
        device_id: String,
    },
    /// One configured tool in a workspace, by kind and normalized name.
    Tool {
        workspace_id: String,
        kind: ToolKind,
        canonical_name: String,
    },
    /// An account with an external identity provider. Not wired in v1.
    ExternalAccount {
        provider: String,
        account_id: String,
    },
    /// A concrete host path. Reserved for a future fence migration; the fence
    /// owns containment today. Not wired in v1.
    HostPath { canonical_path: String },
    /// A canonical `cairn://` resource.
    ///
    /// A bucket place's URI is [`crate::bucket_place::BucketPlace`]'s id-keyed
    /// authority key, and a grant there covers every place beneath it by whole
    /// path segment ([`AuthorityScope::covers`]). Every other resource URI
    /// matches exactly.
    Resource { canonical_uri: String },
    /// The runner's execution queue, spanning its projects. `Write` moves,
    /// parks or unparks an execution in the asking thread's slice.
    ExecutionQueue { workspace_id: String },
    /// How one store bookmark catches up with its base. `Write` sets or clears
    /// its merge catch-up mode, which exempts that one branch from replay and
    /// turns on its landing review gate.
    BranchCatchUp {
        project_id: String,
        bookmark: String,
    },
    /// The workspace's message collections: an issue's, a node's, a task's
    /// or a thread's `/messages`. `Write` is appending a message to one. Only
    /// an enrolled outside agent's grant names it: Cairn's own runs post
    /// messages under the authority of the run they are.
    Messages { workspace_id: String },
    /// One secret slot the operator supplied on a `secret_slot` card. `Run` is
    /// a consumer using its value. The place carries the slot's minted
    /// reference as well as its name, so a slot deleted and recreated under
    /// the same name is a different place, and no grant minted for the old
    /// slot can match it. Only the supply transaction mints a grant here, and
    /// only one bound by [`AuthorityConstraint::SlotBinding`] covers a request.
    SecretSlot {
        workspace_id: String,
        slot_ref: String,
        /// The scope's key: `ws` or `project:<id>`.
        scope: String,
        name: String,
    },
}

/// What operation is performed at a place.
///
/// Truthful operations only. There is deliberately no `ManageCapabilities`,
/// `ActAsIdentity`, `ExpandReach`, or `DestroyCrossBoundary`: those name why an
/// operation matters, which is policy's job, and encoding them here would make
/// the same physical write carry different scope names depending on how someone
/// felt about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityAction {
    Read,
    Write,
    Run,
    /// Reserved for the executor adapter. Not produced in v1.
    Enroll,
    /// Reserved for the executor adapter. Not produced in v1.
    Revoke,
    /// Hold a whole machine for one holder: an executor place's lease
    /// (docs/executor.md, "Machine leases"). Distinct from `Write`, the
    /// machine-service selection, which stays bound to its exact act.
    Lease,
}

impl AuthorityAction {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityAction::Read => "read",
            AuthorityAction::Write => "write",
            AuthorityAction::Run => "run",
            AuthorityAction::Enroll => "enroll",
            AuthorityAction::Revoke => "revoke",
            AuthorityAction::Lease => "lease",
        }
    }
}

/// A normalized authority scope: exactly a place and an action.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AuthorityScope {
    pub place: AuthorityPlace,
    pub action: AuthorityAction,
}

/// Escape the `/` and `:` that structure a shorthand so two different places can
/// never render to the same string. Without this, a settings section literally
/// named `mcp/linear` would collide with a tool place.
fn shorthand_segment(raw: &str) -> String {
    raw.replace('%', "%25")
        .replace('/', "%2F")
        .replace(':', "%3A")
}

impl AuthorityScope {
    pub fn new(place: AuthorityPlace, action: AuthorityAction) -> Self {
        Self { place, action }
    }

    /// Human-readable shorthand, e.g. `workspace/default/tool/mcp/linear:write`.
    ///
    /// Derived from the structured form, never parsed back into one: security
    /// decisions use [`AuthorityScope`] itself. The shorthand is injective (see
    /// [`shorthand_segment`]) so it is safe to use as a storage index key that a
    /// structural comparison then confirms.
    pub fn shorthand(&self) -> String {
        let place = match &self.place {
            AuthorityPlace::Workspace { workspace_id } => {
                format!("workspace/{}", shorthand_segment(workspace_id))
            }
            AuthorityPlace::WorkspaceSettings {
                workspace_id,
                section,
            } => format!(
                "workspace/{}/settings/{}",
                shorthand_segment(workspace_id),
                shorthand_segment(section)
            ),
            AuthorityPlace::Project { project_id } => {
                format!("project/{}", shorthand_segment(project_id))
            }
            AuthorityPlace::Executor {
                runner_device_id,
                executor_id,
                device_id,
            } => format!(
                "executor/{}/{}/{}",
                shorthand_segment(runner_device_id),
                shorthand_segment(executor_id),
                shorthand_segment(device_id)
            ),
            AuthorityPlace::Tool {
                workspace_id,
                kind,
                canonical_name,
            } => format!(
                "workspace/{}/tool/{}/{}",
                shorthand_segment(workspace_id),
                kind.as_str(),
                shorthand_segment(canonical_name)
            ),
            AuthorityPlace::ExternalAccount {
                provider,
                account_id,
            } => format!(
                "account/{}/{}",
                shorthand_segment(provider),
                shorthand_segment(account_id)
            ),
            AuthorityPlace::HostPath { canonical_path } => {
                format!("host/{}", shorthand_segment(canonical_path))
            }
            AuthorityPlace::Resource { canonical_uri } => {
                format!("resource/{}", shorthand_segment(canonical_uri))
            }
            AuthorityPlace::ExecutionQueue { workspace_id } => {
                format!("workspace/{}/queue", shorthand_segment(workspace_id))
            }
            AuthorityPlace::BranchCatchUp {
                project_id,
                bookmark,
            } => format!(
                "project/{}/branch/{}/catch-up",
                shorthand_segment(project_id),
                shorthand_segment(bookmark)
            ),
            AuthorityPlace::Messages { workspace_id } => {
                format!("workspace/{}/messages", shorthand_segment(workspace_id))
            }
            AuthorityPlace::SecretSlot {
                workspace_id,
                slot_ref,
                scope,
                name,
            } => format!(
                "workspace/{}/secret-slot/{}/{}/{}",
                shorthand_segment(workspace_id),
                shorthand_segment(scope),
                shorthand_segment(name),
                shorthand_segment(slot_ref)
            ),
        };
        format!("{place}:{}", self.action.as_str())
    }

    /// The bucket place this scope names, if it names one.
    pub fn bucket_place(&self) -> Option<crate::bucket_place::BucketPlace> {
        match &self.place {
            AuthorityPlace::Resource { canonical_uri } => {
                crate::bucket_place::BucketPlace::parse_canonical(canonical_uri)
            }
            _ => None,
        }
    }

    /// Whether a grant at this scope covers a request at `request`.
    ///
    /// Equality, or, for two bucket places at the same action, segment
    /// containment: a grant on a folder covers every path beneath it and no
    /// lookalike sibling. This is the only place containment is decided.
    pub fn covers(&self, request: &AuthorityScope) -> bool {
        if self == request {
            return true;
        }
        if self.action != request.action {
            return false;
        }
        match (self.bucket_place(), request.bucket_place()) {
            (Some(granted), Some(asked)) => granted.contains(&asked),
            _ => false,
        }
    }

    /// The storage keys a grant covering this scope can sit under: for a
    /// bucket place, the shorthand of the place and of every place above it
    /// at the same action; otherwise this scope's own shorthand.
    /// [`Self::covers`] confirms each candidate.
    pub fn candidate_keys(&self) -> Vec<String> {
        match self.bucket_place() {
            Some(place) => place
                .ancestors()
                .into_iter()
                .map(|ancestor| ancestor.scope(self.action).shorthand())
                .collect(),
            None => vec![self.shorthand()],
        }
    }

    /// Stable discriminant for the place, stored alongside the scope so a query
    /// can filter by family without parsing JSON.
    pub fn place_kind(&self) -> &'static str {
        match &self.place {
            AuthorityPlace::Workspace { .. } => "workspace",
            AuthorityPlace::WorkspaceSettings { .. } => "workspace_settings",
            AuthorityPlace::Project { .. } => "project",
            AuthorityPlace::Executor { .. } => "executor",
            AuthorityPlace::Tool { .. } => "tool",
            AuthorityPlace::ExternalAccount { .. } => "external_account",
            AuthorityPlace::HostPath { .. } => "host_path",
            AuthorityPlace::Resource { .. } => "resource",
            AuthorityPlace::ExecutionQueue { .. } => "execution_queue",
            AuthorityPlace::BranchCatchUp { .. } => "branch_catch_up",
            AuthorityPlace::Messages { .. } => "messages",
            AuthorityPlace::SecretSlot { .. } => "secret_slot",
        }
    }
}

// ============================================================================
// The concrete mutation a request performs
// ============================================================================

/// The shape of the transition a `Write` performs at its place.
///
/// A scope is intentionally coarse (`Tool(…) + Write` covers install, edit, and
/// removal alike) so that the vocabulary stays small. The mutation mode is what
/// a constraint narrows against, so an operator can approve reconfiguring a
/// server without also approving deleting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityMutation {
    Create,
    Update,
    Delete,
}

impl AuthorityMutation {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityMutation::Create => "create",
            AuthorityMutation::Update => "update",
            AuthorityMutation::Delete => "delete",
        }
    }
}

/// The identity of a **resultant** MCP server configuration: what would
/// actually be registered and, later, executed or connected to.
///
/// A scope names the registry entry (`tool/mcp/linear`); this names what will
/// live at it. The two are deliberately separate — the place is still the place
/// whatever is configured there — and keeping configuration identity in a
/// constraint is what lets a standing approval mean "this exact server" rather
/// than "anything anyone ever registers under this name".
///
/// Only the algorithm, the encoding version, and the digest are carried. The
/// digest is taken over the configuration **as authored**, so a `${TOKEN}`
/// reference is hashed as the literal string `${TOKEN}`: changing which secret
/// a server reads changes the identity, while no secret value is ever read,
/// expanded, stored, or rendered to produce one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct McpConfigFingerprint {
    /// Digest algorithm, e.g. `sha256`.
    pub algorithm: String,
    /// Version of the canonical encoding fed to the digest. Bumped whenever the
    /// field set or its ordering changes, so two builds can never disagree
    /// about what a digest covers while producing the same string.
    pub encoding_version: u32,
    /// Lowercase hex digest.
    pub digest: String,
}

impl McpConfigFingerprint {
    /// Short display form for a prompt or a grant listing.
    pub fn short(&self) -> String {
        let head: String = self.digest.chars().take(12).collect();
        format!("{}:v{}:{head}", self.algorithm, self.encoding_version)
    }
}

/// A canonical sha256 encoder for authority identities: every field is written
/// as a length-prefixed key and a length-prefixed value, so no value can
/// impersonate a field boundary and two different inputs cannot produce the
/// same byte stream by splicing. Every digest a grant binds to (an MCP
/// configuration, a catalog binding, an act) is taken through this one
/// encoder, each under its own domain.
pub struct CanonicalEncoder {
    hasher: sha2::Sha256,
}

impl CanonicalEncoder {
    pub fn new(domain: &str, version: u32) -> Self {
        let mut encoder = Self {
            hasher: <sha2::Sha256 as sha2::Digest>::new(),
        };
        encoder.field("domain", domain);
        encoder.field("encoding", &version.to_string());
        encoder
    }

    pub fn field(&mut self, key: &str, value: &str) {
        use sha2::Digest;
        self.hasher.update((key.len() as u64).to_be_bytes());
        self.hasher.update(key.as_bytes());
        self.hasher.update((value.len() as u64).to_be_bytes());
        self.hasher.update(value.as_bytes());
    }

    /// An ordered sequence: the count is hashed too, so a list cannot be
    /// lengthened or shortened without changing the digest.
    pub fn sequence(&mut self, key: &str, values: &[String]) {
        self.field(key, &values.len().to_string());
        for (index, value) in values.iter().enumerate() {
            self.field(&format!("{key}[{index}]"), value);
        }
    }

    /// An unordered map, canonicalized by sorting keys. `HashMap` iteration
    /// order is arbitrary and varies run to run, so without this the same
    /// configuration would fingerprint differently on each attempt and no
    /// standing grant could ever be reused.
    pub fn map(&mut self, key: &str, values: &std::collections::HashMap<String, String>) {
        let sorted: std::collections::BTreeMap<&String, &String> = values.iter().collect();
        self.field(key, &sorted.len().to_string());
        for (name, value) in sorted {
            self.field(&format!("{key}.key"), name);
            self.field(&format!("{key}.value"), value);
        }
    }

    /// A JSON value, canonicalized: every node is tagged with its type before
    /// its content, arrays keep their order and count, and object keys are
    /// sorted. The same value therefore digests the same whatever order its
    /// keys arrived in, while `"1"` and `1`, or `{"a.b":1}` and
    /// `{"a":{"b":1}}`, stay distinct.
    pub fn json(&mut self, key: &str, value: &serde_json::Value) {
        use serde_json::Value;
        let content = format!("{key}.value");
        match value {
            Value::Null => self.field(key, "null"),
            Value::Bool(flag) => {
                self.field(key, "bool");
                self.field(&content, if *flag { "true" } else { "false" });
            }
            Value::Number(number) => {
                self.field(key, "number");
                self.field(&content, &number.to_string());
            }
            Value::String(text) => {
                self.field(key, "string");
                self.field(&content, text);
            }
            Value::Array(items) => {
                self.field(key, "array");
                self.field(&format!("{key}.len"), &items.len().to_string());
                for (index, item) in items.iter().enumerate() {
                    self.json(&format!("{key}[{index}]"), item);
                }
            }
            Value::Object(entries) => {
                self.field(key, "object");
                self.field(&format!("{key}.len"), &entries.len().to_string());
                let sorted: std::collections::BTreeMap<&String, &Value> = entries.iter().collect();
                for (name, item) in sorted {
                    self.field(&format!("{key}.key"), name);
                    self.json(&content, item);
                }
            }
        }
    }

    pub fn finish(self) -> String {
        hex::encode(self.finish_bytes())
    }

    pub fn finish_bytes(self) -> [u8; 32] {
        use sha2::Digest;
        self.hasher.finalize().into()
    }
}

/// Digest algorithm behind [`ActDigest`] and [`ActBinding`].
pub const ACT_DIGEST_ALGORITHM: &str = "sha256";

/// Version of what an [`ActBinding`] is taken over: the canonical encoding an
/// adapter feeds an act, and the salt the binding puts ahead of it. Bump on any
/// change to either, so one binding can never name two acts.
///
/// Version 1 was an unsalted digest of the act. A binding stored at version 1
/// names no act (see [`ActBinding::names`]).
pub const ACT_DIGEST_ENCODING_VERSION: u32 = 2;

/// Bytes of OS randomness each [`ActBinding`] is salted with.
pub const ACT_SALT_BYTES: usize = 32;

const ACT_DIGEST_DOMAIN: &str = "cairn.authority.act";
const ACT_BINDING_DOMAIN: &str = "cairn.authority.act.salted";

/// The identity of the one concrete act a request performs: the resolved
/// content of the change, such as the value written to a settings section or
/// the account a reset is spent from.
///
/// A scope names where an act lands and a mutation mode names its kind; this
/// names the act itself, which is what an operator answering **Once** was
/// shown. Each adapter computes it from the resolved input both check points
/// derive the request from, never from the request's summary or other agent
/// prose, and never from live state that can change between the gate and the
/// pre-persist re-check, since the two must name the same act.
///
/// It is unsalted, so it never leaves memory: it is not serializable, and its
/// `Debug` form shows nothing of it. The content it is taken over can carry a
/// credential, and an unsalted hash of it would let anyone who read it and
/// knew the rest of the content confirm a guessed secret, or tell two
/// identical acts apart from two different ones. What is stored or rendered is
/// an [`ActBinding`].
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ActDigest([u8; 32]);

impl std::fmt::Debug for ActDigest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ActDigest(..)")
    }
}

impl ActDigest {
    /// Digest the act `kind` names, with `encode` feeding its resolved content.
    /// `kind` separates adapters, so two kinds of act never share a digest even
    /// when their content encodes alike.
    pub fn of(kind: &str, encode: impl FnOnce(&mut CanonicalEncoder)) -> Self {
        let mut encoder = CanonicalEncoder::new(ACT_DIGEST_DOMAIN, ACT_DIGEST_ENCODING_VERSION);
        encoder.field("act", kind);
        encode(&mut encoder);
        Self(encoder.finish_bytes())
    }

    /// The unsalted digest in hex, so a test can assert it is stored nowhere.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn unsalted_hex(&self) -> String {
        hex::encode(self.0)
    }
}

/// An act as a card and a `Once` grant hold it: the [`ActDigest`] taken again
/// under a random salt drawn for that one card.
///
/// The salt is stored beside the digest, and matching recomputes the binding
/// under it, so each grant names its act without naming it the way any other
/// grant does: two grants for the identical act store different digests, and
/// no stored digest can be looked up in a table precomputed over likely acts.
/// A guess at a secret inside the act can still be checked by someone who
/// holds the binding and the rest of the act; closing that would take a keyed
/// digest under a secret the reader cannot reach, and there is no such key to
/// reuse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActBinding {
    pub algorithm: String,
    pub encoding_version: u32,
    /// Hex. Absent on a binding stored before acts were salted, which names no
    /// act; it still parses, so the grant that carries it can be read, listed
    /// and asked about again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub salt: Option<String>,
    pub digest: String,
}

impl ActBinding {
    /// Bind `act` under a fresh salt from the operating system's random number
    /// generator.
    pub fn fresh(act: &ActDigest) -> Self {
        let mut salt = [0u8; ACT_SALT_BYTES];
        getrandom::fill(&mut salt)
            .expect("the operating system's random number generator is available");
        Self::salted(act, &salt)
    }

    fn salted(act: &ActDigest, salt: &[u8]) -> Self {
        Self {
            algorithm: ACT_DIGEST_ALGORITHM.to_string(),
            encoding_version: ACT_DIGEST_ENCODING_VERSION,
            salt: Some(hex::encode(salt)),
            digest: Self::digest(act, salt),
        }
    }

    fn digest(act: &ActDigest, salt: &[u8]) -> String {
        let mut encoder = CanonicalEncoder::new(ACT_BINDING_DOMAIN, ACT_DIGEST_ENCODING_VERSION);
        encoder.field("salt", &hex::encode(salt));
        encoder.field("act", &hex::encode(act.0));
        encoder.finish()
    }

    /// Whether this binding names `act`, recomputed under the binding's own
    /// salt. A binding without a full salt, or from another encoding, names
    /// nothing.
    pub fn names(&self, act: &ActDigest) -> bool {
        if self.algorithm != ACT_DIGEST_ALGORITHM
            || self.encoding_version != ACT_DIGEST_ENCODING_VERSION
        {
            return false;
        }
        let Some(salt) = self.salt.as_deref().and_then(|salt| hex::decode(salt).ok()) else {
            return false;
        };
        salt.len() == ACT_SALT_BYTES && Self::digest(act, &salt) == self.digest
    }

    /// Short display form for a grant listing.
    pub fn short(&self) -> String {
        let head: String = self.digest.chars().take(12).collect();
        format!("{}:v{}:{head}", self.algorithm, self.encoding_version)
    }
}

/// Read whatever a stored request carries for its act, and keep none of it. A
/// prompt stored before acts were salted holds an unsalted digest there, and
/// it must still parse: an authority prompt that fails to parse is no longer
/// recognised as one.
fn discard_stored_act<'de, D>(deserializer: D) -> Result<Option<ActDigest>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <serde::de::IgnoredAny as Deserialize>::deserialize(deserializer)?;
    Ok(None)
}

/// Typed, system-derived facts about the concrete change a request performs.
///
/// These come from the resolved bytes or configuration that would actually be
/// persisted, never from agent-authored text, and they are what a grant's
/// constraints are matched against. A fact absent here cannot satisfy a
/// constraint that requires it, which is what makes a missing fingerprint a
/// refusal rather than a wildcard.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthorityFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_capacity: Option<LeaseCapacity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_operation: Option<LeaseOperation>,
    /// A queue move requires one exact approval, never a lifetime grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_move: Option<QueueMovePreview>,
    /// The resultant MCP server configuration this request would leave behind
    /// (for a delete, the entry it would remove).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mcp_config: Option<McpConfigFingerprint>,
    /// The id of the thread the asking run acts for, resolved from the run's
    /// own job (never from anything the run wrote). Set on an execution-queue
    /// request, where a grant is bound to one thread.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acting_thread: Option<String>,
    /// The one concrete act this request performs, which a `Once` grant binds
    /// to. In memory only: see [`ActDigest`]. A stored request reads back
    /// without it, and its card carries the act as an [`ActBinding`] instead.
    #[serde(default, skip_serializing, deserialize_with = "discard_stored_act")]
    pub act: Option<ActDigest>,
    /// The use of a secret slot this request makes, as the broker witnessed it
    /// at the call site: which consumer is running, where it is sending, and
    /// the generation it would read. Set on every `SecretSlot` request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secret_slot: Option<SlotUse>,
    /// Who a run citing a standing grant of reach is, read from its own job.
    /// Set on every reach request ([`AuthorityRequest::requires_reach_binding`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder: Option<crate::standing_grant::HolderFacts>,
    /// The fingerprint of the widening a cited grant row stores beside it,
    /// recomputed from that stored widening at use time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub widening: Option<String>,
}

/// Which consumer uses a slot. A fact the broker witnesses from the entry
/// point that is running, never a principal: the consumer is code inside the
/// runner, and a principal that named itself at its own call site would prove
/// nothing the entry point does not already prove.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SlotConsumer {
    /// The storage backend's request signer.
    StorageBackend,
    /// One configured MCP server, by its credential key and the identity of
    /// its authored configuration. Editing the server changes the identity.
    McpServer {
        canonical_name: String,
        fingerprint: McpConfigFingerprint,
    },
}

/// One use of a secret slot: the bound facts a [`AuthorityConstraint::SlotBinding`]
/// compares against, all exact.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotUse {
    pub consumer: SlotConsumer,
    pub audience: Option<crate::secret_slot::HttpOrigin>,
    pub generation: u64,
}

/// Why the storage backend used its slot. Closed: each purpose is either
/// journaled in windows (a bulk operation the orchestrator or one decision
/// carries out in many requests) or once per act (an act a principal
/// authorized on its own).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageUsePurpose {
    /// The archive's writes: offload and sweep.
    ArchiveWrite,
    /// The archive's reads: hydration and read-back.
    ArchiveRead,
    /// One pass of the drain from the file archive into the bucket.
    ArchiveDrain,
    /// One backup pass, or a scheduler tick's subject discovery.
    BackupPass,
    /// Listing snapshots or the instances with backups.
    Catalog,
    /// The storage backend check.
    Check,
    /// A restore of one snapshot.
    Restore,
    /// A verify of one snapshot.
    Verify,
    /// One presigned URL handed to a named recipient.
    Presign,
}

impl StorageUsePurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ArchiveWrite => "archive_write",
            Self::ArchiveRead => "archive_read",
            Self::ArchiveDrain => "archive_drain",
            Self::BackupPass => "backup_pass",
            Self::Catalog => "catalog",
            Self::Check => "check",
            Self::Restore => "restore",
            Self::Verify => "verify",
            Self::Presign => "presign",
        }
    }

    /// Whether uses under this purpose are journaled as windows (an opening
    /// row, then one row per window) rather than as one row for the act.
    pub fn coalesced(self) -> bool {
        matches!(
            self,
            Self::ArchiveWrite
                | Self::ArchiveRead
                | Self::ArchiveDrain
                | Self::BackupPass
                | Self::Catalog
        )
    }
}

/// Which row of a storage operation a journal row is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotUsePhase {
    /// A windowed operation's decision, written before its first request.
    Open,
    /// One closed window of a windowed operation's uses.
    Window,
    /// A per-act purpose's single row, written before its first request; also
    /// the refusal row a session writes when its grant is withdrawn.
    Act,
}

/// Why a windowed operation's final window closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotUseEnded {
    /// The operation finished.
    Finished,
    /// The grant the operation was opened under was revoked, or the slot is
    /// gone.
    Refused,
    /// Another grant or generation now admits the slot (a rotation or a new
    /// supply); the next use opens anew under it.
    Superseded,
    /// The operation was dropped without finishing.
    Dropped,
    /// The runner shut down.
    Shutdown,
}

impl SlotUseEnded {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Finished => "finished",
            Self::Refused => "refused",
            Self::Superseded => "superseded",
            Self::Dropped => "dropped",
            Self::Shutdown => "shutdown",
        }
    }
}

/// Who a presigned URL is handed to: a Cairn principal, or an address when
/// the recipient is not one. Typed and validated, never free text, so the
/// journal names a recipient rather than repeating a caller's claim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    try_from = "PresignRecipientWire"
)]
pub enum PresignRecipient {
    Principal(crate::identity::PrincipalRef),
    Address(crate::identity::Address),
}

#[derive(Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
enum PresignRecipientWire {
    Principal(crate::identity::PrincipalRef),
    Address(crate::identity::Address),
}

impl PresignRecipient {
    /// Refuse a recipient that names no one.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Principal(principal) => principal
                .validate_at(crate::identity::PrincipalPosition::DurableSubject)
                .map_err(|error| format!("invalid presign recipient: {error}")),
            Self::Address(address) => address
                .validate()
                .map_err(|error| format!("invalid presign recipient: {error}")),
        }
    }
}

impl TryFrom<PresignRecipientWire> for PresignRecipient {
    type Error = String;

    fn try_from(wire: PresignRecipientWire) -> Result<Self, Self::Error> {
        let recipient = match wire {
            PresignRecipientWire::Principal(principal) => Self::Principal(principal),
            PresignRecipientWire::Address(address) => Self::Address(address),
        };
        recipient.validate()?;
        Ok(recipient)
    }
}

/// The operation a storage slot use belongs to, as `kind:id`
/// (`backup_run:42`, `archive_drain:<start ms>`, `restore:<uuid>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationRef {
    pub kind: String,
    pub id: String,
}

impl OperationRef {
    pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            id: id.into(),
        }
    }
}

impl std::fmt::Display for OperationRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.kind, self.id)
    }
}

/// What a storage slot use journals beside its decision: which operation it
/// belongs to and, for a window, what the window covered. The causing
/// principal is the row's own principal, never repeated here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotUseRecord {
    pub purpose: StorageUsePurpose,
    /// One operation's id, shared by its opening, window and final rows.
    pub operation_id: String,
    pub phase: SlotUsePhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<OperationRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<SlotUseWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<PresignRecipient>,
    /// How the invoker who caused the operation verifiably appeared, on its
    /// opening or act row. The row's decision actor and appearance are the
    /// grant's decider; this is the caller's own evidence, which tells two
    /// acts by one machine principal apart (a desktop operator's check from
    /// the orchestrator's own work).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub appearance: Option<crate::identity::AppearanceSnapshot>,
}

/// One window's counts. `bytes` is request payload bytes only (a download's
/// body is not counted); `keys_sha256` is the SHA-256 of the window's sorted
/// distinct object keys joined by `\n`, so the window can be matched against
/// the bucket later.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotUseWindow {
    pub seq: u64,
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    pub use_count: u64,
    pub object_count: u64,
    pub bytes: u64,
    pub keys_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_key: Option<String>,
    #[serde(rename = "final")]
    pub is_final: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<SlotUseEnded>,
}

impl SlotUseRecord {
    /// Why this record cannot be journaled, if it cannot: a window row
    /// carries its counts and only a window row does, `ended` only on a
    /// final window, and a presign names its recipient.
    pub fn invalid(&self) -> Option<&'static str> {
        if self.operation_id.trim().is_empty() {
            return Some("a slot use names its operation id");
        }
        match (self.phase, &self.window) {
            (SlotUsePhase::Window, None) => return Some("a window row carries its counts"),
            (SlotUsePhase::Open | SlotUsePhase::Act, Some(_)) => {
                return Some("only a window row carries counts");
            }
            _ => {}
        }
        if let Some(window) = &self.window {
            if window.ended.is_some() && !window.is_final {
                return Some("only a final window says why it ended");
            }
            if window.window_end_ms < window.window_start_ms {
                return Some("a window ends after it starts");
            }
        }
        // A windowed purpose opens and closes windows; a per-act purpose
        // writes only its act row. An `Act` row is also any purpose's refusal.
        if self.appearance.is_some() && self.phase == SlotUsePhase::Window {
            return Some("the invoker's appearance rides on the opening or act row");
        }
        if !self.purpose.coalesced() && self.phase != SlotUsePhase::Act {
            return Some("a per-act purpose writes only its act row");
        }
        if self.purpose == StorageUsePurpose::Presign {
            match &self.recipient {
                None => return Some("a presign names its recipient"),
                Some(recipient) if recipient.validate().is_err() => {
                    return Some("a presign's recipient is invalid");
                }
                Some(_) => {}
            }
        } else if self.recipient.is_some() {
            return Some("only a presign names a recipient");
        }
        None
    }
}

/// A normalized authorization request: the resolved scope plus the concrete
/// mutation and the typed facts derived from it, ready for policy
/// classification and grant matching.
///
/// `summary` is system-rendered from the resolved target for the approval
/// prompt. It is descriptive only — it never participates in matching, so no
/// agent-authored prose can widen what a grant covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityRequest {
    pub scope: AuthorityScope,
    /// The transition a write performs. A read states none, and a request that
    /// states none never matches a grant narrowed by
    /// [`AuthorityConstraint::MutationModes`].
    #[serde(default)]
    pub mutation: Option<AuthorityMutation>,
    pub summary: String,
    #[serde(default)]
    pub facts: AuthorityFacts,
}

/// The queue positions and other owners shown when a move is requested.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueMovePreview {
    pub asking_thread: String,
    pub issue_ref: String,
    pub issue_title: String,
    pub from: usize,
    pub to: usize,
    pub displaced_threads: Vec<QueueMoveImpact>,
    pub unowned_entries: usize,
    /// The thread the entry belongs to, set only when that is not the asking
    /// thread (`no thread` for an entry whose issue hangs from none).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_thread: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueMoveImpact {
    pub thread: String,
    pub entries: usize,
}

impl AuthorityRequest {
    pub fn is_queue_move(&self) -> bool {
        matches!(self.scope.place, AuthorityPlace::ExecutionQueue { .. })
            && self.facts.queue_move.is_some()
    }

    pub fn new(scope: AuthorityScope, mutation: AuthorityMutation, summary: String) -> Self {
        Self {
            scope,
            mutation: Some(mutation),
            summary,
            facts: AuthorityFacts::default(),
        }
    }

    /// A request that changes nothing at its place, so states no mutation.
    pub fn read(scope: AuthorityScope, summary: String) -> Self {
        Self {
            scope,
            mutation: None,
            summary,
            facts: AuthorityFacts::default(),
        }
    }

    /// The one way to build a request at a bucket place: the act, the
    /// asking run's holder facts, and the act's identity for a `Once` card.
    ///
    /// The caller states `Create` or `Update` from the bucket index (whether
    /// the path holds an object); the index's uniqueness is the backstop.
    /// Refuses a run in another project: cross-project bucket access waits on
    /// cairn/9186.
    pub fn bucket(
        place: &crate::bucket_place::BucketPlace,
        act: crate::bucket_place::BucketAct,
        holder: crate::standing_grant::HolderFacts,
        summary: String,
    ) -> Result<Self, String> {
        if holder.project_id != place.project_id {
            return Err(
                "a bucket is reachable only from its own project; cross-project access waits on cairn/9186"
                    .to_string(),
            );
        }
        let digest = ActDigest::of("bucket", |encoder| {
            encoder.field("place", &place.to_canonical_uri());
            encoder.field("act", act.as_str());
        });
        Ok(Self {
            scope: place.scope(act.action()),
            mutation: act.mutation(),
            summary,
            facts: AuthorityFacts::default(),
        }
        .with_holder(holder)
        .with_act(digest))
    }

    /// The bucket place this request names, if it names one.
    pub fn bucket_place(&self) -> Option<crate::bucket_place::BucketPlace> {
        self.scope.bucket_place()
    }

    /// Whether the asking run acts for the thread that owns the bucket place
    /// this request names. The owner holds read and write on its buckets
    /// with no grant; ownership is by thread id, so a rename changes nothing.
    pub fn owned_by_holder(&self) -> bool {
        match (self.bucket_place(), self.facts.holder.as_ref()) {
            (Some(place), Some(facts)) => {
                facts.project_id == place.project_id
                    && facts.thread_id.as_deref() == Some(place.thread_id.as_str())
            }
            _ => false,
        }
    }

    /// The mutation as the journal records it: `create`, `update`, `delete`,
    /// or none for a read.
    pub fn mutation_str(&self) -> Option<&'static str> {
        self.mutation.map(AuthorityMutation::as_str)
    }

    /// Attach the resultant MCP configuration identity.
    pub fn with_mcp_config(mut self, fingerprint: McpConfigFingerprint) -> Self {
        self.facts.mcp_config = Some(fingerprint);
        self
    }

    /// Attach the thread the asking run acts for.
    pub fn with_acting_thread(mut self, thread_id: impl Into<String>) -> Self {
        self.facts.acting_thread = Some(thread_id.into());
        self
    }

    /// Attach the identity of the concrete act.
    pub fn with_act(mut self, act: ActDigest) -> Self {
        self.facts.act = Some(act);
        self
    }

    /// Attach the slot use the broker witnessed.
    pub fn with_slot_use(mut self, slot_use: SlotUse) -> Self {
        self.facts.secret_slot = Some(slot_use);
        self
    }

    /// Attach who the citing run is and the widening the cited row opens.
    pub fn with_reach(
        mut self,
        holder: crate::standing_grant::HolderFacts,
        widening_fingerprint: String,
    ) -> Self {
        self.facts.holder = Some(holder);
        self.facts.widening = Some(widening_fingerprint);
        self
    }

    /// Whether this request is a run citing a standing grant of reach (a host
    /// login, a signed-in tool), and therefore may only be authorized by a
    /// grant bound to a holder and to the exact widening the operator signed.
    ///
    /// Decided by the reach facts, not the place: `ExternalAccount + Run` also
    /// names a model account's use, which a reach grant must never cover and
    /// which needs no holder. The `Holder` and `Widening` constraints are
    /// never vacuous, so a reach grant covers only a request carrying these
    /// facts, and this floor keeps every other grant off a request that does.
    pub fn requires_reach_binding(&self) -> bool {
        self.facts.widening.is_some()
            || (self.facts.holder.is_some() && !self.requires_holder_binding())
    }

    /// Whether this request leases a whole machine, and therefore may only be
    /// authorized by its exact act (`Once`) or by a standing grant bound to a
    /// holder: the project or the thread it was accepted from. A standing
    /// lease grant that names no holder authorizes nothing.
    ///
    /// A bucket place is held the same way: a grant there that names neither
    /// its one act nor a holder (an issue, a thread, or one run) says nothing
    /// about whose runs may read or write it, so it covers nothing.
    pub fn requires_holder_binding(&self) -> bool {
        matches!(
            (&self.scope.place, self.scope.action),
            (AuthorityPlace::Executor { .. }, AuthorityAction::Lease)
        ) || self.bucket_place().is_some()
    }

    /// Attach who the asking run is, read from its own job: the holder a
    /// standing lease grant binds and is matched against.
    pub fn with_holder(mut self, holder: crate::standing_grant::HolderFacts) -> Self {
        self.facts.holder = Some(holder);
        self
    }

    /// Whether this request uses a secret slot, and therefore may only be
    /// authorized by a grant bound to the consumer, audience and generation
    /// the operator stored it for.
    pub fn requires_slot_binding(&self) -> bool {
        matches!(self.scope.place, AuthorityPlace::SecretSlot { .. })
    }

    /// The act this request performs, bound under a fresh salt, for the card
    /// that asks about it. `None` when the request names no act.
    pub fn bind_act(&self) -> Option<ActBinding> {
        self.facts.act.as_ref().map(ActBinding::fresh)
    }

    /// Whether this request writes an MCP server entry, and therefore may only
    /// be authorized by a grant bound to a configuration identity.
    ///
    /// Read/Run at a tool place are excluded: invoking an already-configured
    /// server exercises existing authority and must never be gated on matching
    /// the config it was approved with.
    pub fn requires_mcp_config_binding(&self) -> bool {
        matches!(
            (&self.scope.place, self.scope.action),
            (
                AuthorityPlace::Tool {
                    kind: ToolKind::McpServer,
                    ..
                },
                AuthorityAction::Write
            )
        )
    }

    /// Whether this request acts on the execution queue, and therefore may
    /// only be authorized by a grant bound to the thread asking.
    ///
    /// A thread is not a principal yet: a standing grant otherwise binds to
    /// no one, and "let judgment reorder the fleet" must not become "let any
    /// run reorder the fleet". The [`AuthorityConstraint::ActingThread`]
    /// constraint carries that binding until a thread principal exists.
    pub fn requires_thread_binding(&self) -> bool {
        matches!(self.scope.place, AuthorityPlace::ExecutionQueue { .. })
    }

    /// Whether this request may only be authorized by a grant bound to its
    /// exact act, whatever that grant's lifetime.
    ///
    /// Decided by the scope alone, so a stored request, which has lost its
    /// act, is still known to need one. The only write at an executor place
    /// is selecting a machine service there (`executor.machine_services`),
    /// which starts a standing process outside every fence: an approval of
    /// "write executor X" says nothing about what would run, so no grant that
    /// does not name the act covers one.
    pub fn requires_act_binding(&self) -> bool {
        self.is_queue_move()
            || matches!(
                (&self.scope.place, self.scope.action),
                (AuthorityPlace::Executor { .. }, AuthorityAction::Write)
            )
    }
}

// ============================================================================
// Constraints
// ============================================================================

/// A typed narrowing attached to a grant.
///
/// Constraints only ever narrow: a grant with no constraints covers its whole
/// scope, and adding one can only reduce what matches. There is deliberately no
/// constraint that widens place coverage, no wildcard, and no predicate
/// language — a grant that could grow its own reach is not auditable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "constraint", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthorityConstraint {
    #[serde(rename_all = "camelCase")]
    LeaseCapacity {
        max_cores: Option<u32>,
        max_memory_bytes: Option<u64>,
    },
    /// Only these exact settings sections.
    SettingsSections { sections: Vec<String> },
    /// Only these exact mutation modes.
    MutationModes { modes: Vec<AuthorityMutation> },
    /// Only this exact resultant MCP server configuration.
    ///
    /// Bound to the configuration the operator was actually shown, so reusing
    /// an approval requires reproducing what it approved. Changing the command,
    /// transport, URL, arguments, environment or header wiring, OAuth
    /// configuration, enabled state, scope, or server name all change the
    /// digest and re-prompt.
    McpConfig { fingerprint: McpConfigFingerprint },
    /// Only a request from a run acting for this thread (by id).
    ///
    /// The operator approves a queue act for the thread named on the card,
    /// so the approval must not answer for another thread that asks for the
    /// same scope, whatever its lifetime.
    ActingThread { thread_id: String },
    /// Only this exact act.
    ///
    /// Attached to `Once` grants only. A card shows one act, and Once answers
    /// "this, this time", so the grant must not be spendable by a different
    /// act in the same scope that happens to arrive first. Turn, session and
    /// standing grants mean "this kind of act" and do not carry it.
    ExactAct { digest: ActBinding },
    /// Only this consumer, presenting to this audience, reading this
    /// generation of the slot. Minted only by a `secret_slot` supply, from
    /// what the card showed when the operator pressed Store.
    SlotBinding {
        consumer: SlotConsumer,
        audience: Option<crate::secret_slot::HttpOrigin>,
        generation: u64,
    },
    /// Only a run inside this holder (a project, or the one run that asked).
    /// Minted only by accepting a `grant` request; distinct from
    /// [`Self::ActingThread`], which says who may move queue work and never
    /// covers a reach.
    Holder {
        holder: crate::standing_grant::GrantHolder,
    },
    /// Only the widening the operator signed: the fingerprint of the
    /// [`ReachWidening`](crate::standing_grant::ReachWidening) stored beside
    /// the row. A row whose stored widening fingerprints differently covers
    /// nothing.
    Widening { fingerprint: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LeaseCapacity {
    pub cores: Option<u32>,
    pub memory_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LeaseOperation {
    Acquire,
    Renew,
    Resize,
}

impl LeaseOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Acquire => "acquire",
            Self::Renew => "renew",
            Self::Resize => "resize",
        }
    }

    pub fn requires_standing(self) -> bool {
        self == Self::Renew
    }
}

impl LeaseCapacity {
    pub fn valid(self) -> bool {
        self.fits(Some(u32::MAX), Some(u64::MAX))
    }

    fn fits(self, max_cores: Option<u32>, max_memory_bytes: Option<u64>) -> bool {
        (self.cores.is_some() || self.memory_bytes.is_some())
            && self
                .cores
                .is_none_or(|cores| cores > 0 && max_cores.is_some_and(|max| cores <= max))
            && self
                .memory_bytes
                .is_none_or(|bytes| bytes > 0 && max_memory_bytes.is_some_and(|max| bytes <= max))
    }
}

impl AuthorityConstraint {
    /// Whether this constraint permits `request`. A constraint that does not
    /// apply to the request's place is vacuously satisfied; narrowing happens
    /// where the constraint is meaningful.
    pub fn covers(&self, request: &AuthorityRequest) -> bool {
        match self {
            AuthorityConstraint::LeaseCapacity {
                max_cores,
                max_memory_bytes,
            } => {
                request.scope.action == AuthorityAction::Lease
                    && matches!(&request.scope.place, AuthorityPlace::Executor { .. })
                    && request
                        .facts
                        .lease_capacity
                        .is_some_and(|capacity| capacity.fits(*max_cores, *max_memory_bytes))
            }
            AuthorityConstraint::SettingsSections { sections } => match &request.scope.place {
                AuthorityPlace::WorkspaceSettings { section, .. } => sections.contains(section),
                _ => true,
            },
            // Never vacuous: a request that states no mutation (a read) is
            // not one of the modes, so an append grant never covers it.
            AuthorityConstraint::MutationModes { modes } => request
                .mutation
                .is_some_and(|mutation| modes.contains(&mutation)),
            AuthorityConstraint::McpConfig { fingerprint } => {
                if !request.requires_mcp_config_binding() {
                    return true;
                }
                // A request that could not name what it would configure does
                // not match a constraint that names one. Treating an absent
                // fingerprint as "anything" is precisely the substitution this
                // constraint exists to prevent.
                request.facts.mcp_config.as_ref() == Some(fingerprint)
            }
            AuthorityConstraint::ActingThread { thread_id } => {
                if !request.requires_thread_binding() {
                    return true;
                }
                // A request that names no thread matches no thread: an absent
                // fact is never a wildcard.
                request.facts.acting_thread.as_ref() == Some(thread_id)
            }
            // An act is never vacuous: a request that cannot name its act is
            // not the act the operator approved.
            AuthorityConstraint::ExactAct { digest } => request
                .facts
                .act
                .as_ref()
                .is_some_and(|act| digest.names(act)),
            AuthorityConstraint::SlotBinding {
                consumer,
                audience,
                generation,
            } => {
                if !request.requires_slot_binding() {
                    return true;
                }
                // A use the broker could not witness matches no binding.
                request.facts.secret_slot.as_ref().is_some_and(|used| {
                    used.consumer == *consumer
                        && used.audience == *audience
                        && used.generation == *generation
                })
            }
            // Never vacuous: a reach grant covers only a run citing it, never
            // a model account's use or any other request at its place.
            AuthorityConstraint::Holder { holder } => request
                .facts
                .holder
                .as_ref()
                .is_some_and(|facts| holder.covers(facts)),
            AuthorityConstraint::Widening { fingerprint } => {
                request.facts.widening.as_ref() == Some(fingerprint)
            }
        }
    }

    fn is_holder(&self) -> bool {
        matches!(self, AuthorityConstraint::Holder { .. })
    }

    fn is_widening(&self) -> bool {
        matches!(self, AuthorityConstraint::Widening { .. })
    }

    fn is_slot_binding(&self) -> bool {
        matches!(self, AuthorityConstraint::SlotBinding { .. })
    }

    fn is_mcp_config(&self) -> bool {
        matches!(self, AuthorityConstraint::McpConfig { .. })
    }

    fn is_acting_thread(&self) -> bool {
        matches!(self, AuthorityConstraint::ActingThread { .. })
    }

    fn is_exact_act(&self) -> bool {
        matches!(self, AuthorityConstraint::ExactAct { .. })
    }
}

/// Versioned envelope for a grant's constraint set.
///
/// The version is checked on load, not coerced: a grant persisted by a future
/// encoding is refused, because silently ignoring a constraint we do not
/// understand would widen an approval the operator actually narrowed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityConstraintSet {
    pub version: u32,
    pub constraints: Vec<AuthorityConstraint>,
}

impl Default for AuthorityConstraintSet {
    fn default() -> Self {
        Self {
            version: AUTHORITY_MODEL_VERSION,
            constraints: Vec::new(),
        }
    }
}

impl AuthorityConstraintSet {
    pub fn new(constraints: Vec<AuthorityConstraint>) -> Self {
        Self {
            version: AUTHORITY_MODEL_VERSION,
            constraints,
        }
    }

    /// The constraints an operator's approval of `request` earns for
    /// `lifetime`: exactly what the card showed, and no wider.
    ///
    /// - always the mutation mode shown, so approving "reconfigure linear"
    ///   does not also approve removing it;
    /// - for an MCP write, the configuration identity, so the approval covers
    ///   that server and not merely its name;
    /// - for an execution-queue act, the thread that asked, whatever the
    ///   lifetime: a standing approval is "let judgment do this", never "let
    ///   any run do this";
    /// - for `Once`, the act itself, so the single use is spent only by the act
    ///   the card described. `act` is the binding the card was raised with
    ///   ([`AuthorityRequest::bind_act`]), because a stored request no longer
    ///   carries its unsalted act;
    /// - for an act-bound request ([`AuthorityRequest::requires_act_binding`]),
    ///   the act at every lifetime, so a turn, session or standing approval of
    ///   one machine-service selection is an approval of that selection only.
    ///
    /// A request missing a fact its approval must bind is an error rather than
    /// a wider grant: minting without the binding would either authorize more
    /// than was shown or, under the structural floors, authorize nothing while
    /// looking valid.
    pub fn for_approval(
        request: &AuthorityRequest,
        act: Option<&ActBinding>,
        lifetime: AuthorityLifetimeKind,
    ) -> Result<Self, String> {
        // A slot grant is minted only by the supply that stored its value,
        // never by an approval of a request.
        if request.requires_slot_binding() {
            return Err(
                "a secret slot is bound only by the operator storing it on a secret_slot card"
                    .to_string(),
            );
        }
        // A reach is minted only by accepting a `grant` request, from the
        // widening it froze at filing; a prompt's approval never mints one.
        if request.requires_reach_binding() {
            return Err(
                "a reach is granted only by the operator accepting a grant request".to_string(),
            );
        }
        let mut constraints = Vec::new();
        if let Some(mutation) = request.mutation {
            constraints.push(AuthorityConstraint::MutationModes {
                modes: vec![mutation],
            });
        }
        if request.requires_mcp_config_binding() {
            let fingerprint = request.facts.mcp_config.clone().ok_or_else(|| {
                "this MCP approval does not name the configuration it would authorize".to_string()
            })?;
            constraints.push(AuthorityConstraint::McpConfig { fingerprint });
        }
        if request.requires_thread_binding() {
            let thread_id = request.facts.acting_thread.clone().ok_or_else(|| {
                "this queue approval does not name the thread it would authorize".to_string()
            })?;
            constraints.push(AuthorityConstraint::ActingThread { thread_id });
        }
        if lifetime == AuthorityLifetimeKind::Once || request.requires_act_binding() {
            let digest = act.cloned().ok_or_else(|| {
                "this approval does not name the exact act it would authorize".to_string()
            })?;
            constraints.push(AuthorityConstraint::ExactAct { digest });
        }
        if let Some(place) = request.bucket_place() {
            let facts = request.facts.holder.as_ref().ok_or_else(|| {
                "this bucket approval does not name the holder it would authorize".to_string()
            })?;
            if facts.project_id != place.project_id {
                return Err(
                    "a bucket is reachable only from its own project; cross-project access waits on cairn/9186"
                        .to_string(),
                );
            }
            match lifetime {
                // The exact act above binds a Once approval.
                AuthorityLifetimeKind::Once => {}
                // Run-anchored: the grant's principal is the run, and the
                // holder says so to the bucket floor.
                AuthorityLifetimeKind::Turn | AuthorityLifetimeKind::Session => {
                    constraints.push(AuthorityConstraint::Holder {
                        holder: crate::standing_grant::GrantHolder::Run {
                            project_id: facts.project_id.clone(),
                            run_id: facts.run_id.clone(),
                        },
                    });
                }
                // Standing binds the asker's issue while it is open, else
                // its thread; never the whole project.
                AuthorityLifetimeKind::Standing => {
                    let holder = match (&facts.issue, &facts.thread_id) {
                        (Some(issue), _) if !issue.resolved => {
                            crate::standing_grant::GrantHolder::Issue {
                                project_id: facts.project_id.clone(),
                                issue_id: issue.issue_id.clone(),
                                under_thread: None,
                            }
                        }
                        (_, Some(thread_id)) => crate::standing_grant::GrantHolder::Thread {
                            project_id: facts.project_id.clone(),
                            thread_id: thread_id.clone(),
                        },
                        _ => {
                            return Err(
                                "a standing bucket grant holds an open issue or a thread, and the asking run acts for neither"
                                    .to_string(),
                            )
                        }
                    };
                    constraints.push(AuthorityConstraint::Holder { holder });
                }
            }
        } else if request.requires_holder_binding() {
            match lifetime {
                AuthorityLifetimeKind::Once => {}
                AuthorityLifetimeKind::Standing => {
                    if request.facts.lease_capacity.is_some() {
                        return Err("capacity lease standing grants require explicit operator-set bounds and a service holder".to_string());
                    }
                    let facts = request.facts.holder.as_ref().ok_or_else(|| {
                        "this machine lease approval does not name the holder it would authorize"
                            .to_string()
                    })?;
                    let holder = match &facts.thread_id {
                        Some(thread_id) => crate::standing_grant::GrantHolder::Thread {
                            project_id: facts.project_id.clone(),
                            thread_id: thread_id.clone(),
                        },
                        None => crate::standing_grant::GrantHolder::Project {
                            project_id: facts.project_id.clone(),
                        },
                    };
                    constraints.push(AuthorityConstraint::Holder { holder });
                }
                AuthorityLifetimeKind::Turn | AuthorityLifetimeKind::Session => {
                    return Err(
                        "a machine lease is approved once or always, never for a turn or a session"
                            .to_string(),
                    );
                }
            }
        }
        Ok(Self::new(constraints))
    }

    /// The thread an `ActingThread` constraint binds, if the set has one.
    pub fn acting_thread(&self) -> Option<&str> {
        self.constraints
            .iter()
            .find_map(|constraint| match constraint {
                AuthorityConstraint::ActingThread { thread_id } => Some(thread_id.as_str()),
                _ => None,
            })
    }

    /// The holder a `Holder` constraint binds, if the set has one.
    pub fn holder(&self) -> Option<&crate::standing_grant::GrantHolder> {
        self.constraints
            .iter()
            .find_map(|constraint| match constraint {
                AuthorityConstraint::Holder { holder } => Some(holder),
                _ => None,
            })
    }

    /// The widening fingerprint a `Widening` constraint binds, if any.
    pub fn widening_fingerprint(&self) -> Option<&str> {
        self.constraints
            .iter()
            .find_map(|constraint| match constraint {
                AuthorityConstraint::Widening { fingerprint } => Some(fingerprint.as_str()),
                _ => None,
            })
    }

    /// Whether the set binds one exact act.
    pub fn binds_exact_act(&self) -> bool {
        self.constraints
            .iter()
            .any(AuthorityConstraint::is_exact_act)
    }

    /// Parse a persisted constraint set, refusing an unknown encoding version.
    pub fn parse(json: &str) -> Result<Self, String> {
        let set: AuthorityConstraintSet = serde_json::from_str(json)
            .map_err(|e| format!("unreadable authority constraints: {e}"))?;
        if set.version != AUTHORITY_MODEL_VERSION {
            return Err(format!(
                "authority constraint version {} is not understood by this build (expected {AUTHORITY_MODEL_VERSION})",
                set.version
            ));
        }
        Ok(set)
    }

    pub fn covers(&self, request: &AuthorityRequest) -> bool {
        // An MCP write may only be authorized by a grant that binds the
        // configuration identity. This is a structural floor rather than one
        // more constraint to satisfy: an unconstrained grant — whether minted
        // before this rule existed or by a future code path that forgot to
        // attach the constraint — must not authorize an MCP mutation at all,
        // because "approved for tool/mcp/linear" says nothing about what runs.
        if request.requires_mcp_config_binding()
            && !self
                .constraints
                .iter()
                .any(AuthorityConstraint::is_mcp_config)
        {
            return false;
        }
        // The same floor for the execution queue: a grant that names no
        // thread says nothing about who may move or start work, so it
        // authorizes no queue act at all.
        if request.requires_thread_binding()
            && !self
                .constraints
                .iter()
                .any(AuthorityConstraint::is_acting_thread)
        {
            return false;
        }
        // And for an act-bound request: a grant that names no act, whatever
        // its lifetime and however it was minted, was not an approval of this
        // one. The `ExactAct` constraint itself then requires the act to match.
        if request.requires_act_binding() && !self.binds_exact_act() {
            return false;
        }
        // And for a secret slot: a grant that names no consumer, audience and
        // generation, whoever minted it, authorizes no use of the value.
        if request.requires_slot_binding()
            && !self
                .constraints
                .iter()
                .any(AuthorityConstraint::is_slot_binding)
        {
            return false;
        }
        // And for a machine lease: a grant that names neither the one act nor
        // a holder says nothing about who may take the machine, so it
        // authorizes no lease, whoever minted it.
        if request.requires_holder_binding()
            && !self.binds_exact_act()
            && !self.constraints.iter().any(|constraint| {
                constraint.is_holder()
                    || matches!(constraint, AuthorityConstraint::LeaseCapacity { .. })
            })
        {
            return false;
        }
        // And for a bucket: the asking run, the grant's holder and the place
        // are all in one project, whatever minted the grant. Cross-project
        // access waits on cairn/9186.
        if let Some(place) = request.bucket_place() {
            let asker_in_project = request
                .facts
                .holder
                .as_ref()
                .is_some_and(|facts| facts.project_id == place.project_id);
            let holder_in_project = self
                .holder()
                .is_none_or(|holder| holder.project_id() == place.project_id);
            if !asker_in_project || !holder_in_project {
                return false;
            }
        }
        // And for a reach: a grant that names no holder or no widening says
        // nothing about whose run may hold the reach or what it opens, so it
        // authorizes no use of it, whoever minted it.
        if request.requires_reach_binding()
            && !(self.constraints.iter().any(AuthorityConstraint::is_holder)
                && self
                    .constraints
                    .iter()
                    .any(AuthorityConstraint::is_widening))
        {
            return false;
        }
        self.constraints
            .iter()
            .all(|constraint| constraint.covers(request))
    }
}

// ============================================================================
// Principal, audience, lifetime, provenance
// ============================================================================

/// Who exercised the authority.
///
/// For an anchored lifetime (`Once`, `Turn`, `Session`) the principal is part of
/// the binding: the grant authorizes the run it was minted for and no other.
/// Without that, a single-use approval the operator granted to one run could be
/// consumed by a different run that happened to ask for the same scope
/// concurrently, and the journal would record an allow attributed to a principal
/// the operator never saw.
///
/// A `Standing` grant is NOT bound to a run — see [`AuthorityLifetime::Standing`]
/// — but one whose `actor` is set is bound to that actor.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AuthorityPrincipal {
    /// Canonical node URI, when the request came from a node.
    pub node_uri: Option<String>,
    pub run_id: Option<String>,
    pub agent_id: Option<String>,
    /// The verified principal acting, typed. Set for an act that no run makes,
    /// such as a write through a page, where the run fields above are all
    /// `None`. It carries whatever principal the verified appearance names (a
    /// `Human` for a JWT caller, a `Machine` for this install's desktop) and is
    /// never relabeled to fit a role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<crate::identity::PrincipalRef>,
    /// What the actor acted through, when that is not the actor itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<AuthorityInstrument>,
}

/// The artifact an actor acted through. An instrument is context, not a
/// principal: it holds no authority of its own and is never a delegation hop.
/// "Actor X, through page P@v owned by thread T", or "actor X, through the
/// database browser, in thread T's rows".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthorityInstrument {
    Page {
        /// The canonical page URI.
        page: String,
        version: u32,
        /// The canonical URI of the thread that owns the page and supplies its
        /// authority context. Owning a page is not evidence of authoring a
        /// particular version of it.
        owner: String,
    },
    /// The app's database browser, which the operator used in their own
    /// webview to write rows of a thread's database.
    DbBrowser {
        /// The canonical URI of the thread whose rows were written.
        owner: String,
    },
    /// The runner of this install, carrying the actor's earlier acceptance of
    /// an operator request across its own restart
    /// (`RequestAcceptance::carried_from`). The runner asserted the carry;
    /// the actor stays the principal of the act it accepted.
    RunnerCarry { install_id: String },
}

/// The context a grant is bound to. Contextual binding is separate from the
/// scope name on purpose: the same scope means the same thing everywhere, and
/// the audience is what says *where this particular approval applies*.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityAudience {
    pub workspace_id: String,
    pub project_id: Option<String>,
    /// Resolved executor/device, for the future executor adapter.
    pub executor_id: Option<String>,
    pub device_id: Option<String>,
}

impl AuthorityAudience {
    pub fn workspace(workspace_id: impl Into<String>) -> Self {
        Self {
            workspace_id: workspace_id.into(),
            project_id: None,
            executor_id: None,
            device_id: None,
        }
    }
}

/// How long a grant is good for, with the anchor that defines "still current".
///
/// Distinct from the fence's `PermissionScope`, which is a containment
/// exception for a concrete host path held in process memory. An
/// [`AuthorityLifetime`] is journaled, survives a runner restart, and is
/// revocable.
///
/// The anchor is also the binding: `Once`, `Turn`, and `Session` each belong to
/// exactly one run, so they cannot leak to another principal. `Standing` is
/// deliberately unanchored — that is what standing means, and it is why it is
/// listable and revocable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "lifetime", rename_all = "snake_case")]
pub enum AuthorityLifetime {
    /// One authorization, consumed atomically with the decision that cites it.
    Once { request_id: String },
    /// Every matching authorization within one canonical turn.
    Turn { turn_id: String },
    /// Every matching authorization within one durable job session.
    Session { session_id: String },
    /// Until it expires or is revoked.
    ///
    /// Standing authority is **workspace-wide on this install**: it is not bound
    /// to the run, node, agent, or project that requested it, and any later run
    /// asking for the same scope is authorized by it. That breadth is the point
    /// — an operator choosing "always" is answering "stop asking me about this",
    /// not "allow this one agent" — and it is why standing is the only lifetime
    /// that is listed and revocable rather than expiring on its own.
    ///
    /// The one binding a standing grant may carry is its principal's `actor`
    /// (tenet 1334): with `actor = Some(P)` it authorizes only an asking actor
    /// exactly equal to the durable subject P, such as one served-API client;
    /// with `None` it keeps the workspace-wide meaning above.
    Standing,
}

impl AuthorityLifetime {
    pub fn kind(&self) -> AuthorityLifetimeKind {
        match self {
            AuthorityLifetime::Once { .. } => AuthorityLifetimeKind::Once,
            AuthorityLifetime::Turn { .. } => AuthorityLifetimeKind::Turn,
            AuthorityLifetime::Session { .. } => AuthorityLifetimeKind::Session,
            AuthorityLifetime::Standing => AuthorityLifetimeKind::Standing,
        }
    }

    /// The anchor id, or `None` for `Standing`.
    pub fn anchor(&self) -> Option<&str> {
        match self {
            AuthorityLifetime::Once { request_id } => Some(request_id),
            AuthorityLifetime::Turn { turn_id } => Some(turn_id),
            AuthorityLifetime::Session { session_id } => Some(session_id),
            AuthorityLifetime::Standing => None,
        }
    }
}

/// The lifetime an operator picked, before the anchor is resolved from context.
/// This is what crosses the API/UI boundary; the service turns it into an
/// anchored [`AuthorityLifetime`], so a caller can never choose its own anchor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityLifetimeKind {
    Once,
    Turn,
    Session,
    Standing,
}

impl AuthorityLifetimeKind {
    pub const ALL: [AuthorityLifetimeKind; 4] = [
        AuthorityLifetimeKind::Once,
        AuthorityLifetimeKind::Turn,
        AuthorityLifetimeKind::Session,
        AuthorityLifetimeKind::Standing,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityLifetimeKind::Once => "once",
            AuthorityLifetimeKind::Turn => "turn",
            AuthorityLifetimeKind::Session => "session",
            AuthorityLifetimeKind::Standing => "standing",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw {
            "once" => Ok(AuthorityLifetimeKind::Once),
            "turn" => Ok(AuthorityLifetimeKind::Turn),
            "session" => Ok(AuthorityLifetimeKind::Session),
            "standing" => Ok(AuthorityLifetimeKind::Standing),
            other => Err(format!(
                "unknown authority lifetime '{other}'; expected once|turn|session|standing"
            )),
        }
    }
}

/// Where a grant came from and who is answerable for it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AuthorityProvenance {
    /// What minted the grant, e.g. `"operator_prompt"`.
    pub issuer: String,
    /// Validated identity that made the decision. Historical grants omit it.
    #[serde(default)]
    pub decision_actor: Option<crate::identity::PrincipalRef>,
    /// Immutable evidence for how the decision actor appeared at decision time.
    #[serde(default)]
    pub appearance_snapshot: Option<crate::identity::AppearanceSnapshot>,
    /// Legacy, untyped approver label retained only for historical decoding.
    #[serde(default)]
    pub approver: Option<String>,
    /// The permission request / proposal that prompted the approval.
    pub request_uri: Option<String>,
    /// The issue or node the approval happened under.
    pub node_uri: Option<String>,
    pub rationale: Option<String>,
    /// For a grant a thread delegated: the standing grants that formed the
    /// thread's own access to the place, so revoking one of them ends this
    /// grant too. Empty when the thread delegated as the place's owner.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delegated_from: Vec<String>,
}

// ============================================================================
// Grant
// ============================================================================

/// A journaled binding of a scope to a principal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityGrant {
    pub id: String,
    pub scope: AuthorityScope,
    pub principal: AuthorityPrincipal,
    pub audience: AuthorityAudience,
    pub lifetime: AuthorityLifetime,
    pub constraints: AuthorityConstraintSet,
    pub provenance: AuthorityProvenance,
    pub created_at: i64,
    pub expires_at: Option<i64>,
    pub consumed_at: Option<i64>,
    pub revoked_at: Option<i64>,
    /// When the grant ended because what it depended on ended: its issue
    /// resolved, its delegating thread closed, its issue moved away from that
    /// thread, or a grant it derived from was revoked.
    #[serde(default)]
    pub lapsed_at: Option<i64>,
}

/// The live context an authorization happens in: which audience the request
/// resolved to, and which lifetime anchors are currently in force.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthorityContext {
    pub audience: Option<AuthorityAudience>,
    /// The run asking. Compared against an anchored grant's principal, so a
    /// single-use or turn/session approval cannot be spent by another run.
    pub run_id: Option<String>,
    pub turn_id: Option<String>,
    pub session_id: Option<String>,
    /// The permission request being adjudicated, if this authorization is the
    /// redispatch of an answered prompt.
    pub request_id: Option<String>,
    /// The typed principal asking, when the request comes from an
    /// authenticated actor rather than a run (a served-API client). Compared
    /// against an actor-bound standing grant; it is carried from the verified
    /// appearance, never inferred from a key, a name or a place.
    pub actor: Option<crate::identity::PrincipalRef>,
}

/// Why a grant did not match. Returned rather than a bare `bool` so a denial is
/// diagnosable from the journal instead of requiring a debugger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantMismatch {
    Scope,
    Audience,
    Principal,
    Constraints,
    Expired,
    Revoked,
    Consumed,
    AnchorNotCurrent,
    Lapsed,
}

impl GrantMismatch {
    pub fn as_str(self) -> &'static str {
        match self {
            GrantMismatch::Scope => "scope",
            GrantMismatch::Audience => "audience",
            GrantMismatch::Principal => "principal",
            GrantMismatch::Constraints => "constraints",
            GrantMismatch::Expired => "expired",
            GrantMismatch::Revoked => "revoked",
            GrantMismatch::Consumed => "consumed",
            GrantMismatch::AnchorNotCurrent => "anchor_not_current",
            GrantMismatch::Lapsed => "lapsed",
        }
    }
}

impl AuthorityGrant {
    /// Whether this grant authorizes `request` in `context` at time `now`.
    ///
    /// Every condition is an equality or a currency check — there is no partial
    /// credit and no nearest match. A grant either covers exactly what is being
    /// asked, in exactly the context it was issued for, or it does not apply.
    pub fn check(
        &self,
        request: &AuthorityRequest,
        context: &AuthorityContext,
        now: i64,
    ) -> Result<(), GrantMismatch> {
        if !self.scope.covers(&request.scope) {
            return Err(GrantMismatch::Scope);
        }
        if context.audience.as_ref() != Some(&self.audience) {
            return Err(GrantMismatch::Audience);
        }
        if !self.principal_matches(context) {
            return Err(GrantMismatch::Principal);
        }
        if request.facts.lease_capacity.is_some()
            && match self.lifetime {
                AuthorityLifetime::Once { .. } => request
                    .facts
                    .lease_operation
                    .is_some_and(LeaseOperation::requires_standing),
                AuthorityLifetime::Standing => {
                    !matches!(&self.principal.actor,
                    Some(crate::identity::PrincipalRef::Agent { node, run_id: None })
                    if crate::identity::is_service_principal(node))
                        || !self.constraints.constraints.iter().any(|constraint| {
                            matches!(constraint, AuthorityConstraint::LeaseCapacity { .. })
                        })
                }
                _ => true,
            }
        {
            return Err(GrantMismatch::Constraints);
        }
        if (request.is_queue_move() && !matches!(self.lifetime, AuthorityLifetime::Once { .. }))
            || !self.constraints.covers(request)
        {
            return Err(GrantMismatch::Constraints);
        }
        // A Once grant authorizes one exact act, structurally: one that does
        // not bind its act (minted before the binding existed, or by a path
        // that forgot it) covers nothing, so the operator is asked again
        // rather than having the first act in scope spend an approval given
        // for a different one. This floor is per lifetime rather than a model
        // version bump, because a version bump would also refuse every
        // standing grant, whose meaning did not change.
        if matches!(self.lifetime, AuthorityLifetime::Once { .. })
            && !self.constraints.binds_exact_act()
        {
            return Err(GrantMismatch::Constraints);
        }
        if self.revoked_at.is_some() {
            return Err(GrantMismatch::Revoked);
        }
        if self.consumed_at.is_some() {
            return Err(GrantMismatch::Consumed);
        }
        if self.lapsed_at.is_some() {
            return Err(GrantMismatch::Lapsed);
        }
        if self.expires_at.is_some_and(|expiry| expiry <= now) {
            return Err(GrantMismatch::Expired);
        }
        if !self.anchor_is_current(context) {
            return Err(GrantMismatch::AnchorNotCurrent);
        }
        Ok(())
    }

    pub fn matches(
        &self,
        request: &AuthorityRequest,
        context: &AuthorityContext,
        now: i64,
    ) -> bool {
        self.check(request, context, now).is_ok()
    }

    /// Whether this grant belongs to the run now asking.
    ///
    /// An anchored grant authorizes exactly the run it was minted for. `Once` in
    /// particular relies on this rather than on its anchor: its anchor is the
    /// answered request, which stays "current" until consumption, so without a
    /// principal check two runs racing for the same scope could have one
    /// consume the other's single-use approval.
    ///
    /// `Standing` is exempt from the run binding by definition; see
    /// [`AuthorityLifetime::Standing`]. A standing grant bound to an actor
    /// matches only that actor, and a bound actor that is not a valid durable
    /// subject matches nothing.
    fn principal_matches(&self, context: &AuthorityContext) -> bool {
        if matches!(self.lifetime, AuthorityLifetime::Standing) {
            return match &self.principal.actor {
                None => true,
                Some(bound) => {
                    bound
                        .validate_at(crate::identity::PrincipalPosition::DurableSubject)
                        .is_ok()
                        && context.actor.as_ref() == Some(bound)
                }
            };
        }
        match (self.principal.run_id.as_deref(), context.run_id.as_deref()) {
            (Some(granted), Some(asking)) => granted == asking,
            // A grant minted without a run cannot be shown to belong to the run
            // asking now, and an asking run we cannot identify cannot be shown
            // to own the grant. Both fail closed.
            _ => false,
        }
    }

    /// Whether the grant's lifetime anchor is still the live one.
    ///
    /// A `Once` grant's anchor is the permission request that minted it, so it
    /// is current whenever it has not been consumed — the redispatch that
    /// consumes it may legitimately arrive with no request id in context (a
    /// fresh turn re-driving the verb). Consumption, checked separately and
    /// atomically, is what makes it single-use; [`Self::principal_matches`] is
    /// what keeps it bound to one run.
    fn anchor_is_current(&self, context: &AuthorityContext) -> bool {
        match &self.lifetime {
            AuthorityLifetime::Once { .. } => true,
            AuthorityLifetime::Turn { turn_id } => context.turn_id.as_deref() == Some(turn_id),
            AuthorityLifetime::Session { session_id } => {
                context.session_id.as_deref() == Some(session_id)
            }
            AuthorityLifetime::Standing => true,
        }
    }

    /// True once the grant can never authorize anything again, so a listing can
    /// show it as history rather than as live authority.
    pub fn is_spent(&self, now: i64) -> bool {
        self.revoked_at.is_some()
            || self.consumed_at.is_some()
            || self.lapsed_at.is_some()
            || self.expires_at.is_some_and(|expiry| expiry <= now)
    }

    /// One-word status for listings.
    pub fn status(&self, now: i64) -> &'static str {
        if self.revoked_at.is_some() {
            "revoked"
        } else if self.consumed_at.is_some() {
            "consumed"
        } else if self.lapsed_at.is_some() {
            "lapsed"
        } else if self.expires_at.is_some_and(|expiry| expiry <= now) {
            "expired"
        } else {
            "active"
        }
    }
}

// ============================================================================
// Policy
// ============================================================================

/// Why policy classified a request the way it did. Stable codes: they are
/// journaled and rendered, and a downstream consumer keys off them.
///
/// A reason is not part of the scope. Changing why something needs approval
/// must never change the identity of what is being approved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityReason {
    /// A workspace settings section that changes tools, agent defaults, checks,
    /// setup/terminal commands, or permission settings for every future agent.
    WorkspaceSettingsCapability,
    /// A settings section this build has not classified. Fails closed: a new
    /// authority-bearing section must not become directly writable merely
    /// because nobody remembered to list it.
    UnclassifiedWorkspaceSettingsSection,
    /// Installing, removing, enabling, or reconfiguring a workspace MCP server
    /// wires executable or network capability for every future agent.
    WorkspaceToolCapability,
    /// Changing state on an account the operator holds with an outside
    /// provider that Cairn cannot undo, such as spending a usage-reset credit,
    /// which the provider does not refund.
    ExternalAccountWrite,
    /// An outside client of Cairn's served API spending a remote provider's
    /// account. Only a standing grant bound to that client allows it.
    ServedApiRemoteUse,
    /// An enrolled outside agent reading rendered resources or posting a
    /// message. Only a standing grant bound to that client allows it.
    ApiClientCorrespondence,
    /// A thread changing its executions' positions or park state in the shared
    /// queue, affecting when other threads' work is admitted.
    QueueReorderAcrossThreads,
    /// Removing a stored object: its bytes are deleted for every reader and
    /// every address shows a tombstone instead. Destructive, and it decides
    /// over whatever private matter the object shows, so only the operator may
    /// allow it (cairn/6318).
    StoredContentRemoval,
    /// Setting or clearing one branch's merge catch-up mode: that branch is
    /// never replayed onto its base, and its landing is gated on the owner's
    /// review of declared paths. Only the operator may make that exception.
    BranchCatchUpMode,
    /// Trusting a project's library definitions, confirming the authority one
    /// of them carries, or withdrawing either. A trusted project's files grant
    /// tools, hooks and scripts to every agent that resolves them, so only the
    /// operator decides (cairn/6323).
    ProjectLibraryTrust,
    /// Selecting a machine service on a machine, its pack's artifact or a
    /// binary of someone's naming: a standing process outside every fence that
    /// outlives the run that asked. Only the operator may start one, one exact
    /// act at a time (cairn/6097).
    MachineServiceSelection,
    /// Leasing a whole machine: every other caller's work is held off it and
    /// its inference models are evicted until the lease ends. Approved once,
    /// or always for a project or a thread (cairn/9402).
    ExecutorLease,
    /// A consumer using a secret slot's value. Only the standing grant the
    /// operator's supply minted, bound to that consumer, audience and
    /// generation, allows it.
    SecretSlotUse,
    /// Reading or writing a thread's bucket from outside the owning thread.
    /// A grant the owner delegated to its child issue, or one the operator
    /// approved, allows it.
    BucketAccess,
    /// Within the actor's established authority; no blast radius expansion.
    WithinExistingAuthority,
    /// Structurally invalid or an invariant violation. Approval cannot legalize
    /// it.
    StructurallyInvalid,
}

impl AuthorityReason {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthorityReason::WorkspaceSettingsCapability => "workspace_settings_capability",
            AuthorityReason::UnclassifiedWorkspaceSettingsSection => {
                "unclassified_workspace_settings_section"
            }
            AuthorityReason::WorkspaceToolCapability => "workspace_tool_capability",
            AuthorityReason::ExternalAccountWrite => "external_account_write",
            AuthorityReason::ServedApiRemoteUse => "served_api_remote_use",
            AuthorityReason::ApiClientCorrespondence => "api_client_correspondence",
            AuthorityReason::QueueReorderAcrossThreads => "queue_reorder_across_threads",
            AuthorityReason::StoredContentRemoval => "stored_content_removal",
            AuthorityReason::BranchCatchUpMode => "branch_catch_up_mode",
            AuthorityReason::ProjectLibraryTrust => "project_library_trust",
            AuthorityReason::MachineServiceSelection => "machine_service_selection",
            AuthorityReason::ExecutorLease => "executor_lease",
            AuthorityReason::SecretSlotUse => "secret_slot_use",
            AuthorityReason::BucketAccess => "bucket_access",
            AuthorityReason::WithinExistingAuthority => "within_existing_authority",
            AuthorityReason::StructurallyInvalid => "structurally_invalid",
        }
    }
}

/// How policy classifies a normalized request, before any grant is consulted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthorityPolicy {
    /// Proceed. No grant lookup, no journal entry — ordinary work must stay
    /// free of authorization bookkeeping.
    Direct,
    /// A named authority boundary. An active matching grant authorizes it;
    /// otherwise the operator is asked.
    RequiresApproval(AuthorityReason),
    /// Never allowed. A grant cannot override this.
    Forbidden(AuthorityReason),
}

impl AuthorityPolicy {
    pub fn reason(&self) -> Option<AuthorityReason> {
        match self {
            AuthorityPolicy::Direct => None,
            AuthorityPolicy::RequiresApproval(reason) | AuthorityPolicy::Forbidden(reason) => {
                Some(*reason)
            }
        }
    }
}

/// The outcome of an authorization check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthorityDecision {
    /// Policy said this is ordinary work.
    Direct,
    /// An approval boundary, satisfied by this grant id.
    AllowedByGrant {
        grant_id: String,
        reason: AuthorityReason,
    },
    /// An approval boundary with no matching active grant.
    ApprovalRequired(AuthorityReason),
    /// Structurally refused.
    Forbidden(AuthorityReason),
}

impl AuthorityDecision {
    /// Whether the mutation may proceed.
    pub fn is_allowed(&self) -> bool {
        matches!(
            self,
            AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. }
        )
    }

    /// Stable outcome tag for the authorization journal.
    pub fn as_str(&self) -> &'static str {
        match self {
            AuthorityDecision::Direct => "direct",
            AuthorityDecision::AllowedByGrant { .. } => "allowed_by_grant",
            AuthorityDecision::ApprovalRequired(_) => "approval_required",
            AuthorityDecision::Forbidden(_) => "forbidden",
        }
    }

    pub fn reason(&self) -> Option<AuthorityReason> {
        match self {
            AuthorityDecision::Direct => None,
            AuthorityDecision::AllowedByGrant { reason, .. }
            | AuthorityDecision::ApprovalRequired(reason)
            | AuthorityDecision::Forbidden(reason) => Some(*reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ws_settings(section: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::WorkspaceSettings {
                workspace_id: "default".to_string(),
                section: section.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    fn mcp_tool(name: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::Tool {
                workspace_id: "default".to_string(),
                kind: ToolKind::McpServer,
                canonical_name: name.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    /// The identity every fixture MCP request carries. These tests are about
    /// lifetimes, anchors, principals, and expiry; binding the configuration
    /// consistently on both sides keeps the structural MCP floor satisfied so
    /// it does not mask what they are actually asserting.
    fn fixture_config() -> McpConfigFingerprint {
        McpConfigFingerprint {
            algorithm: "sha256".to_string(),
            encoding_version: 1,
            digest: "fixture-config".to_string(),
        }
    }

    /// The act every fixture request performs, so a fixture Once grant binds
    /// the same act its request names.
    fn fixture_act() -> ActDigest {
        ActDigest::of("fixture", |encoder| encoder.field("act", "the shown act"))
    }

    fn request(scope: AuthorityScope, mutation: AuthorityMutation) -> AuthorityRequest {
        let request =
            AuthorityRequest::new(scope, mutation, "summary".to_string()).with_act(fixture_act());
        if request.requires_mcp_config_binding() {
            request.with_mcp_config(fixture_config())
        } else {
            request
        }
    }

    fn grant(scope: AuthorityScope, lifetime: AuthorityLifetime) -> AuthorityGrant {
        // An MCP grant is always minted with a configuration binding, so a
        // fixture without one would be a grant the system never issues.
        // A Once grant is likewise always minted bound to its act.
        let mut constraints = Vec::new();
        if matches!(
            scope.place,
            AuthorityPlace::Tool {
                kind: ToolKind::McpServer,
                ..
            }
        ) {
            constraints.push(AuthorityConstraint::McpConfig {
                fingerprint: fixture_config(),
            });
        }
        if matches!(lifetime, AuthorityLifetime::Once { .. }) {
            constraints.push(AuthorityConstraint::ExactAct {
                digest: ActBinding::fresh(&fixture_act()),
            });
        }
        let constraints = AuthorityConstraintSet::new(constraints);
        AuthorityGrant {
            id: "grant-1".to_string(),
            scope,
            principal: AuthorityPrincipal {
                node_uri: Some("cairn://p/CAIRN/1/1/builder".to_string()),
                run_id: Some("run-1".to_string()),
                agent_id: Some("build".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace("default"),
            lifetime,
            constraints,
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".to_string(),
                ..Default::default()
            },
            created_at: 100,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn context() -> AuthorityContext {
        AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            run_id: Some("run-1".to_string()),
            turn_id: Some("turn-1".to_string()),
            session_id: Some("session-1".to_string()),
            request_id: None,
            actor: None,
        }
    }

    fn client(id: &str) -> crate::identity::PrincipalRef {
        crate::identity::PrincipalRef::External {
            provider: "cairn-api".into(),
            namespace: "default".into(),
            id: id.into(),
        }
    }

    #[test]
    fn an_actor_bound_standing_grant_authorizes_only_that_actor() {
        let scope = AuthorityScope::new(
            AuthorityPlace::ExternalAccount {
                provider: "openrouter".into(),
                account_id: "acc_or".into(),
            },
            AuthorityAction::Run,
        );
        let req = request(scope.clone(), AuthorityMutation::Update);
        let mut bound = grant(scope, AuthorityLifetime::Standing);
        bound.principal = AuthorityPrincipal {
            actor: Some(client("cli_dig")),
            ..Default::default()
        };
        let asking = |actor: Option<crate::identity::PrincipalRef>| AuthorityContext {
            run_id: None,
            turn_id: None,
            session_id: None,
            actor,
            ..context()
        };
        assert!(bound.matches(&req, &asking(Some(client("cli_dig"))), 100));
        assert_eq!(
            bound.check(&req, &asking(Some(client("cli_sitrep"))), 100),
            Err(GrantMismatch::Principal)
        );
        assert_eq!(
            bound.check(&req, &asking(None), 100),
            Err(GrantMismatch::Principal)
        );
        // Unbound, it keeps the workspace-wide meaning.
        bound.principal = AuthorityPrincipal::default();
        assert!(bound.matches(&req, &asking(Some(client("cli_sitrep"))), 100));
        assert!(bound.matches(&req, &asking(None), 100));
    }

    // ── Scope identity ──────────────────────────────────────────────────────

    #[test]
    fn shorthand_escapes_structural_delimiters_so_places_cannot_collide() {
        // A settings section literally named `mcp/linear` must not render to the
        // same shorthand as the linear MCP tool place.
        let sneaky = ws_settings("mcp/linear");
        assert_ne!(sneaky.shorthand(), mcp_tool("linear").shorthand());
    }

    #[test]
    fn malformed_place_action_and_lifetime_are_rejected() {
        assert!(AuthorityLifetimeKind::parse("eternal").is_err());
    }

    // ── Constraints ─────────────────────────────────────────────────────────

    #[test]
    fn constraints_narrow_sections_and_mutation_modes() {
        let set = AuthorityConstraintSet::new(vec![
            AuthorityConstraint::SettingsSections {
                sections: vec!["backends".to_string()],
            },
            AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            },
        ]);
        assert!(set.covers(&request(ws_settings("backends"), AuthorityMutation::Update)));
        assert!(!set.covers(&request(ws_settings("keybinds"), AuthorityMutation::Update)));
    }

    // ── Matching ────────────────────────────────────────────────────────────

    #[test]
    fn match_fails_on_wrong_tool_action_audience_or_constraint() {
        let base = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        let ctx = context();

        // Different tool.
        assert_eq!(
            base.check(
                &request(mcp_tool("github"), AuthorityMutation::Update),
                &ctx,
                200
            ),
            Err(GrantMismatch::Scope)
        );
        // Different action at the same place.
        let read_scope = AuthorityScope::new(mcp_tool("linear").place, AuthorityAction::Run);
        assert_eq!(
            base.check(&request(read_scope, AuthorityMutation::Update), &ctx, 200),
            Err(GrantMismatch::Scope)
        );
        // Different workspace place.
        let other_ws = AuthorityScope::new(
            AuthorityPlace::Tool {
                workspace_id: "other".to_string(),
                kind: ToolKind::McpServer,
                canonical_name: "linear".to_string(),
            },
            AuthorityAction::Write,
        );
        assert_eq!(
            base.check(&request(other_ws, AuthorityMutation::Update), &ctx, 200),
            Err(GrantMismatch::Scope)
        );
        // Different audience.
        let mut foreign = ctx.clone();
        foreign.audience = Some(AuthorityAudience::workspace("other"));
        assert_eq!(
            base.check(
                &request(mcp_tool("linear"), AuthorityMutation::Update),
                &foreign,
                200
            ),
            Err(GrantMismatch::Audience)
        );
        // Narrowed away by a constraint.
        let mut narrowed = base.clone();
        narrowed.constraints =
            AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            }]);
        assert_eq!(
            narrowed.check(
                &request(mcp_tool("linear"), AuthorityMutation::Delete),
                &ctx,
                200
            ),
            Err(GrantMismatch::Constraints)
        );
    }

    #[test]
    fn expiry_revocation_and_consumption_block_reuse() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let ctx = context();

        let mut expired = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        expired.expires_at = Some(150);
        assert_eq!(expired.check(&req, &ctx, 200), Err(GrantMismatch::Expired));
        // Still live a moment before expiry.
        assert!(expired.matches(&req, &ctx, 100));

        let mut revoked = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        revoked.revoked_at = Some(150);
        assert_eq!(revoked.check(&req, &ctx, 200), Err(GrantMismatch::Revoked));

        let mut consumed = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        consumed.consumed_at = Some(150);
        assert_eq!(
            consumed.check(&req, &ctx, 200),
            Err(GrantMismatch::Consumed)
        );
    }

    #[test]
    fn turn_and_session_grants_expire_with_their_anchor() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);

        let turn = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Turn {
                turn_id: "turn-1".to_string(),
            },
        );
        assert!(turn.matches(&req, &context(), 200));
        let mut next_turn = context();
        next_turn.turn_id = Some("turn-2".to_string());
        assert_eq!(
            turn.check(&req, &next_turn, 200),
            Err(GrantMismatch::AnchorNotCurrent)
        );

        let session = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Session {
                session_id: "session-1".to_string(),
            },
        );
        // A session grant survives the turn advancing — that is the whole
        // difference between the two lifetimes.
        assert!(session.matches(&req, &next_turn, 200));
        let mut next_session = context();
        next_session.session_id = Some("session-2".to_string());
        assert_eq!(
            session.check(&req, &next_session, 200),
            Err(GrantMismatch::AnchorNotCurrent)
        );
    }

    #[test]
    fn an_anchored_grant_belongs_to_the_run_it_was_minted_for() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let once = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        assert!(once.matches(&req, &context(), 200));

        // Another run racing for the same scope must not be able to spend this
        // run's single-use approval.
        let mut other_run = context();
        other_run.run_id = Some("run-2".to_string());
        assert_eq!(
            once.check(&req, &other_run, 200),
            Err(GrantMismatch::Principal)
        );

        // The same holds for turn and session grants.
        for lifetime in [
            AuthorityLifetime::Turn {
                turn_id: "turn-1".to_string(),
            },
            AuthorityLifetime::Session {
                session_id: "session-1".to_string(),
            },
        ] {
            assert_eq!(
                grant(mcp_tool("linear"), lifetime).check(&req, &other_run, 200),
                Err(GrantMismatch::Principal)
            );
        }
    }

    #[test]
    fn an_anchored_grant_fails_closed_when_either_side_has_no_run() {
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let mut anonymous = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        anonymous.principal = AuthorityPrincipal::default();
        assert_eq!(
            anonymous.check(&req, &context(), 200),
            Err(GrantMismatch::Principal)
        );

        let bound = grant(
            mcp_tool("linear"),
            AuthorityLifetime::Once {
                request_id: "perm-1".to_string(),
            },
        );
        let mut unidentified = context();
        unidentified.run_id = None;
        assert_eq!(
            bound.check(&req, &unidentified, 200),
            Err(GrantMismatch::Principal)
        );
    }

    #[test]
    fn standing_authority_is_workspace_wide_by_design() {
        // Standing means "stop asking me about this scope", not "allow this one
        // run", so it deliberately authorizes a different run. This is the
        // breadth that makes it the only lifetime worth listing and revoking.
        let req = request(mcp_tool("linear"), AuthorityMutation::Update);
        let standing = grant(mcp_tool("linear"), AuthorityLifetime::Standing);
        let mut other_run = context();
        other_run.run_id = Some("run-2".to_string());
        assert!(standing.matches(&req, &other_run, 200));
    }
}

#[cfg(test)]
mod exact_act_tests {
    use super::*;

    fn settings(section: &str) -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::WorkspaceSettings {
                workspace_id: "default".to_string(),
                section: section.to_string(),
            },
            AuthorityAction::Write,
        )
    }

    fn value_act(value: serde_json::Value) -> ActDigest {
        ActDigest::of("test.section", |encoder| encoder.json("value", &value))
    }

    fn write(value: serde_json::Value) -> AuthorityRequest {
        AuthorityRequest::new(
            settings("models"),
            AuthorityMutation::Update,
            "change workspace settings section 'models'".to_string(),
        )
        .with_act(value_act(value))
    }

    fn minted(request: &AuthorityRequest, lifetime: AuthorityLifetime) -> AuthorityGrant {
        AuthorityGrant {
            id: "g".to_string(),
            scope: request.scope.clone(),
            principal: AuthorityPrincipal {
                run_id: Some("run-1".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace("default"),
            constraints: AuthorityConstraintSet::for_approval(
                request,
                request.bind_act().as_ref(),
                lifetime.kind(),
            )
            .unwrap(),
            lifetime,
            provenance: AuthorityProvenance::default(),
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn context() -> AuthorityContext {
        AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            run_id: Some("run-1".to_string()),
            turn_id: Some("turn-1".to_string()),
            session_id: Some("session-1".to_string()),
            ..Default::default()
        }
    }

    fn once() -> AuthorityLifetime {
        AuthorityLifetime::Once {
            request_id: "perm-1".to_string(),
        }
    }

    #[test]
    fn a_once_grant_covers_the_value_it_was_shown_and_no_other() {
        let shown = write(serde_json::json!({"pools": ["a"]}));
        let grant = minted(&shown, once());
        assert!(grant.matches(&shown, &context(), 2));
        let other = write(serde_json::json!({"pools": ["b"]}));
        assert_eq!(
            grant.check(&other, &context(), 2),
            Err(GrantMismatch::Constraints)
        );
    }

    #[test]
    fn a_request_that_names_no_act_matches_no_once_grant() {
        let shown = write(serde_json::json!(1));
        let grant = minted(&shown, once());
        let mut unnamed = shown.clone();
        unnamed.facts.act = None;
        assert_eq!(
            grant.check(&unnamed, &context(), 2),
            Err(GrantMismatch::Constraints)
        );
    }

    /// The persisted-without-the-constraint case: a Once grant that does not
    /// bind its act covers nothing, and the operator is asked again.
    #[test]
    fn a_once_grant_that_binds_no_act_covers_nothing() {
        let shown = write(serde_json::json!(1));
        let mut legacy = minted(&shown, once());
        legacy.constraints =
            AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            }]);
        assert_eq!(
            legacy.check(&shown, &context(), 2),
            Err(GrantMismatch::Constraints)
        );
    }

    /// Turn, session and standing grants mean "this kind of act": they bind no
    /// act, and any act in their scope and mode is covered.
    #[test]
    fn wider_lifetimes_cover_every_act_of_their_kind() {
        let shown = write(serde_json::json!(1));
        let other = write(serde_json::json!(2));
        for lifetime in [
            AuthorityLifetime::Turn {
                turn_id: "turn-1".to_string(),
            },
            AuthorityLifetime::Session {
                session_id: "session-1".to_string(),
            },
            AuthorityLifetime::Standing,
        ] {
            let grant = minted(&shown, lifetime.clone());
            assert!(!grant.constraints.binds_exact_act(), "{lifetime:?}");
            assert!(grant.matches(&other, &context(), 2), "{lifetime:?}");
        }
    }

    #[test]
    fn a_once_approval_that_cannot_name_its_act_mints_nothing() {
        let mut unnamed = write(serde_json::json!(1));
        unnamed.facts.act = None;
        AuthorityConstraintSet::for_approval(
            &unnamed,
            unnamed.bind_act().as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap_err();
        // The wider lifetimes never needed one.
        assert!(AuthorityConstraintSet::for_approval(
            &unnamed,
            None,
            AuthorityLifetimeKind::Standing
        )
        .is_ok());
    }

    #[test]
    fn an_exact_act_constraint_round_trips_through_storage() {
        let request = write(serde_json::json!(1));
        let set = AuthorityConstraintSet::for_approval(
            &request,
            request.bind_act().as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap();
        let json = serde_json::to_string(&set).unwrap();
        let parsed = AuthorityConstraintSet::parse(&json).unwrap();
        assert_eq!(parsed, set);
        assert!(parsed
            .constraints
            .iter()
            .all(|constraint| constraint.covers(&request)));
    }

    /// Each binding draws its own salt, so two Once grants for the identical
    /// act store different digests, and each still names that act.
    #[test]
    fn two_bindings_of_one_act_differ_and_each_names_it() {
        let shown = write(serde_json::json!({"api_key": "sk-dummy"}));
        let first = minted(&shown, once());
        let second = minted(&shown, once());
        let binding = |grant: &AuthorityGrant| match &grant.constraints.constraints[..] {
            [.., AuthorityConstraint::ExactAct { digest }] => digest.clone(),
            other => panic!("no act binding: {other:?}"),
        };
        let (a, b) = (binding(&first), binding(&second));
        assert_ne!(a.salt, b.salt);
        assert_ne!(a.digest, b.digest);
        assert_eq!(a.salt.as_deref().map(str::len), Some(ACT_SALT_BYTES * 2));
        for grant in [&first, &second] {
            assert!(grant.matches(&shown, &context(), 2));
        }
    }

    /// A binding moved onto another salt, or onto another act's digest, names
    /// nothing.
    #[test]
    fn a_binding_names_only_its_own_act_under_its_own_salt() {
        let shown = write(serde_json::json!(1));
        let act = shown.facts.act.clone().unwrap();
        let binding = ActBinding::fresh(&act);
        assert!(binding.names(&act));
        assert!(!binding.names(&value_act(serde_json::json!(2))));
        let mut resalted = binding.clone();
        resalted.salt = ActBinding::fresh(&act).salt;
        assert!(!resalted.names(&act));
        let mut short_salt = binding.clone();
        short_salt.salt = Some("00".to_string());
        assert!(!short_salt.names(&act));
    }

    /// Every binding without a full salt authorizes nothing, the act it was
    /// minted for included: one the scrub migration blanked, an empty one, and
    /// even one carrying that act's own unsalted digest. An empty or missing
    /// digest never compares equal to anything.
    #[test]
    fn a_scrubbed_or_unsalted_binding_authorizes_not_even_its_own_act() {
        let shown = write(serde_json::json!({"api_key": "sk-dummy"}));
        let act = shown.facts.act.clone().unwrap();
        let salt = ActBinding::fresh(&act).salt;
        let mut cases = Vec::new();
        for encoding_version in [1, ACT_DIGEST_ENCODING_VERSION] {
            for digest in [String::new(), act.unsalted_hex()] {
                for salt in [None, Some(String::new())] {
                    cases.push(ActBinding {
                        algorithm: ACT_DIGEST_ALGORITHM.to_string(),
                        encoding_version,
                        salt,
                        digest: digest.clone(),
                    });
                }
            }
        }
        // A full salt with the digest blanked away is no better.
        cases.push(ActBinding {
            algorithm: ACT_DIGEST_ALGORITHM.to_string(),
            encoding_version: ACT_DIGEST_ENCODING_VERSION,
            salt,
            digest: String::new(),
        });
        for binding in cases {
            assert!(!binding.names(&act), "{binding:?}");
            let mut grant = minted(&shown, once());
            grant.constraints = AuthorityConstraintSet::new(vec![
                AuthorityConstraint::MutationModes {
                    modes: vec![AuthorityMutation::Update],
                },
                AuthorityConstraint::ExactAct {
                    digest: binding.clone(),
                },
            ]);
            let stored = serde_json::to_string(&grant.constraints).unwrap();
            grant.constraints = AuthorityConstraintSet::parse(&stored).unwrap();
            assert_eq!(
                grant.check(&shown, &context(), 2),
                Err(GrantMismatch::Constraints),
                "{binding:?}"
            );
        }
    }

    /// A request never serializes its unsalted act, and a request stored with
    /// one before salting still parses, without it.
    #[test]
    fn a_stored_request_carries_no_unsalted_act() {
        let shown = write(serde_json::json!({"api_key": "sk-dummy"}));
        let json = serde_json::to_string(&shown).unwrap();
        let act = shown.facts.act.as_ref().unwrap();
        assert!(!json.contains(&act.unsalted_hex()), "{json}");
        assert!(!json.contains("\"act\""), "{json}");
        assert!(!format!("{shown:?}").contains(&act.unsalted_hex()));

        let mut stored: serde_json::Value = serde_json::from_str(&json).unwrap();
        stored["facts"]["act"] = serde_json::json!({
            "algorithm": "sha256",
            "encoding_version": 1,
            "digest": act.unsalted_hex(),
        });
        let parsed: AuthorityRequest = serde_json::from_value(stored).unwrap();
        assert_eq!(parsed.facts.act, None);
        assert_eq!(parsed.scope, shown.scope);
    }

    #[test]
    fn the_canonical_json_digest_ignores_key_order_and_nothing_else() {
        let a = value_act(serde_json::json!({"x": 1, "y": [true, null]}));
        let b = value_act(serde_json::from_str(r#"{"y":[true,null],"x":1}"#).unwrap());
        assert_eq!(a, b);
        for different in [
            serde_json::json!({"x": "1", "y": [true, null]}),
            serde_json::json!({"x": 1, "y": [null, true]}),
            serde_json::json!({"x": 1, "y": [true]}),
            serde_json::json!({"x": 1}),
        ] {
            assert_ne!(value_act(different.clone()), a, "{different}");
        }
        assert_ne!(
            value_act(serde_json::json!({"a.b": 1})),
            value_act(serde_json::json!({"a": {"b": 1}}))
        );
        // Two kinds of act never share a digest over the same content.
        assert_ne!(
            ActDigest::of("one", |encoder| encoder
                .json("value", &serde_json::json!(1))),
            ActDigest::of("two", |encoder| encoder
                .json("value", &serde_json::json!(1)))
        );
    }
}

#[cfg(test)]
mod mcp_constraint_tests {
    use super::*;

    fn fingerprint(digest: &str) -> McpConfigFingerprint {
        McpConfigFingerprint {
            algorithm: "sha256".to_string(),
            encoding_version: 1,
            digest: digest.to_string(),
        }
    }

    fn mcp_write(mutation: AuthorityMutation, digest: Option<&str>) -> AuthorityRequest {
        let request = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::Tool {
                    workspace_id: "default".to_string(),
                    kind: ToolKind::McpServer,
                    canonical_name: "linear".to_string(),
                },
                AuthorityAction::Write,
            ),
            mutation,
            "install workspace MCP server 'linear'".to_string(),
        );
        match digest {
            Some(digest) => request.with_mcp_config(fingerprint(digest)),
            None => request,
        }
    }

    fn bound(digest: &str, mutation: AuthorityMutation) -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![
            AuthorityConstraint::MutationModes {
                modes: vec![mutation],
            },
            AuthorityConstraint::McpConfig {
                fingerprint: fingerprint(digest),
            },
        ])
    }

    #[test]
    fn a_different_configuration_under_the_same_name_does_not() {
        // This is the whole point of the constraint: reusing a server name must
        // not reuse the approval for whatever used to run under it.
        let constraints = bound("config-a", AuthorityMutation::Create);
        assert!(!constraints.covers(&mcp_write(AuthorityMutation::Create, Some("config-b"))));
    }

    #[test]
    fn a_request_that_names_no_configuration_matches_nothing() {
        // An absent fingerprint is not a wildcard. A request that could not say
        // what it would configure must not be able to spend an approval that
        // could.
        let constraints = bound("config-a", AuthorityMutation::Create);
        assert!(!constraints.covers(&mcp_write(AuthorityMutation::Create, None)));
    }

    #[test]
    fn an_unconstrained_grant_never_authorizes_an_mcp_write() {
        // The structural floor. A grant carrying no configuration binding --
        // minted before this rule existed, or by a path that forgot to attach
        // one -- says nothing about what would run, so it authorizes nothing.
        let unconstrained = AuthorityConstraintSet::default();
        assert!(!unconstrained.covers(&mcp_write(AuthorityMutation::Create, Some("config-a"))));
    }

    #[test]
    fn the_mutation_stays_isolated_from_the_configuration() {
        // Matching the config is necessary, not sufficient: approving an
        // install of exactly this server is still not approving its removal.
        let constraints = bound("config-a", AuthorityMutation::Create);
        assert!(!constraints.covers(&mcp_write(AuthorityMutation::Delete, Some("config-a"))));
    }

    #[test]
    fn a_configuration_constraint_does_not_leak_onto_other_places() {
        // Constraints only narrow where they are meaningful. A settings write
        // carries no MCP configuration and must not be refused for lacking one.
        let settings = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::WorkspaceSettings {
                    workspace_id: "default".to_string(),
                    section: "backends".to_string(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            "change workspace settings section 'backends'".to_string(),
        );
        assert!(bound("config-a", AuthorityMutation::Update).covers(&settings));
    }

    #[test]
    fn invoking_a_configured_server_needs_no_configuration_binding() {
        // Running an already-configured tool exercises existing authority. If
        // it required matching the config it was approved with, every ordinary
        // tool call would start failing the moment the server was edited.
        let run = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::Tool {
                    workspace_id: "default".to_string(),
                    kind: ToolKind::McpServer,
                    canonical_name: "linear".to_string(),
                },
                AuthorityAction::Run,
            ),
            AuthorityMutation::Update,
            "invoke linear".to_string(),
        );
        assert!(AuthorityConstraintSet::default().covers(&run));
    }

    #[test]
    fn a_constraint_encoding_this_build_does_not_understand_is_refused() {
        let future = serde_json::json!({"version": AUTHORITY_MODEL_VERSION + 1, "constraints": []})
            .to_string();
        AuthorityConstraintSet::parse(&future).unwrap_err();

        // Including the encoding this change replaced: a v1 grant named a
        // server without naming what runs under it, so honouring one would let
        // a stale approval authorize an arbitrary command.
        let legacy = serde_json::json!({"version": 1, "constraints": []}).to_string();
        assert!(AuthorityConstraintSet::parse(&legacy).is_err());
    }

    #[test]
    fn a_thread_constraint_says_nothing_about_an_mcp_write() {
        let constraints = AuthorityConstraintSet::new(vec![
            AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Create],
            },
            AuthorityConstraint::McpConfig {
                fingerprint: fingerprint("config-a"),
            },
            AuthorityConstraint::ActingThread {
                thread_id: "t-judgment".to_string(),
            },
        ]);
        assert!(constraints.covers(&mcp_write(AuthorityMutation::Create, Some("config-a"))));
    }
}

#[cfg(test)]
mod thread_constraint_tests {
    use super::*;

    fn queue(action: AuthorityAction, thread: Option<&str>) -> AuthorityRequest {
        let request = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExecutionQueue {
                    workspace_id: "default".to_string(),
                },
                action,
            ),
            AuthorityMutation::Update,
            "move cairn/5901 to fleet 1st".to_string(),
        );
        match thread {
            Some(thread) => request.with_acting_thread(thread),
            None => request,
        }
    }

    fn bound(thread: &str) -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![
            AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            },
            AuthorityConstraint::ActingThread {
                thread_id: thread.to_string(),
            },
        ])
    }

    #[test]
    fn the_messages_place_has_its_own_shorthand_and_kind() {
        let scope = AuthorityScope::new(
            AuthorityPlace::Messages {
                workspace_id: "default".to_string(),
            },
            AuthorityAction::Write,
        );
        assert_eq!(scope.shorthand(), "workspace/default/messages:write");
        assert_eq!(scope.place_kind(), "messages");
    }

    #[test]
    fn the_queue_place_has_its_own_shorthand_and_kind() {
        let scope = queue(AuthorityAction::Write, None).scope;
        assert_eq!(scope.shorthand(), "workspace/default/queue:write");
        assert_eq!(scope.place_kind(), "execution_queue");
    }

    #[test]
    fn the_grant_bound_to_a_thread_covers_that_threads_request() {
        assert!(bound("t-judgment").covers(&queue(AuthorityAction::Write, Some("t-judgment"))));
    }

    #[test]
    fn an_unbound_grant_never_covers_a_queue_request() {
        // The structural floor: a grant that names no thread, minted by a
        // path that forgot the binding, authorizes nothing here.
        let request = queue(AuthorityAction::Write, Some("t-judgment"));
        assert!(!AuthorityConstraintSet::default().covers(&request));
    }

    #[test]
    fn another_threads_id_does_not_match() {
        assert!(!bound("t-judgment").covers(&queue(AuthorityAction::Write, Some("t-ui"))));
    }

    #[test]
    fn a_request_that_names_no_thread_matches_nothing() {
        assert!(!bound("t-judgment").covers(&queue(AuthorityAction::Write, None)));
    }

    #[test]
    fn the_thread_constraint_and_fact_round_trip() {
        let constraints = bound("t-judgment");
        let json = serde_json::to_string(&constraints).unwrap();
        assert!(json.contains("\"constraint\":\"acting_thread\""), "{json}");
        assert_eq!(AuthorityConstraintSet::parse(&json).unwrap(), constraints);

        let request = queue(AuthorityAction::Write, Some("t-judgment"));
        let json = serde_json::to_string(&request).unwrap();
        let back: AuthorityRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(back, request);
        // A request without the fact keeps today's encoding.
        let settings_facts = serde_json::to_value(AuthorityFacts::default()).unwrap();
        assert_eq!(settings_facts, serde_json::json!({}));
    }

    #[test]
    fn the_queue_reasons_have_stable_codes() {
        assert_eq!(
            AuthorityReason::QueueReorderAcrossThreads.as_str(),
            "queue_reorder_across_threads"
        );
        assert_eq!(
            AuthorityReason::StoredContentRemoval.as_str(),
            "stored_content_removal"
        );
        assert_eq!(
            AuthorityReason::BranchCatchUpMode.as_str(),
            "branch_catch_up_mode"
        );
        assert_eq!(
            AuthorityReason::MachineServiceSelection.as_str(),
            "machine_service_selection"
        );
    }

    fn machine_service_selection(command: &str) -> AuthorityRequest {
        AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::Executor {
                    runner_device_id: "runner".to_string(),
                    executor_id: "alpha".to_string(),
                    device_id: "device".to_string(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            format!("select kit/probe on alpha, running {command}"),
        )
        .with_act(ActDigest::of("executor.machine_services", |encoder| {
            encoder.field("machine", "alpha");
            encoder.field("key", "kit/probe");
            encoder.field("action", "select");
            encoder.field("command", command);
        }))
    }

    /// A machine-service selection is covered only by a grant bound to its
    /// exact act: never by an unconstrained grant, a grant minted for another
    /// command, or one that names no act, at any lifetime.
    #[test]
    fn only_the_exact_act_covers_a_machine_service_selection() {
        let shown = machine_service_selection("/opt/probe");
        let other = machine_service_selection("/opt/other");
        assert!(shown.requires_act_binding());
        let stored: AuthorityRequest =
            serde_json::from_value(serde_json::to_value(&shown).unwrap()).unwrap();
        assert!(stored.facts.act.is_none());
        assert!(
            stored.requires_act_binding(),
            "a stored request still needs its act"
        );
        assert!(!AuthorityConstraintSet::default().covers(&shown));
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update],
            }])
            .covers(&shown)
        );
        let binding = shown.bind_act().unwrap();
        for lifetime in [
            AuthorityLifetimeKind::Once,
            AuthorityLifetimeKind::Turn,
            AuthorityLifetimeKind::Session,
            AuthorityLifetimeKind::Standing,
        ] {
            assert!(
                AuthorityConstraintSet::for_approval(&stored, None, lifetime).is_err(),
                "{lifetime:?}: an approval that names no act mints nothing"
            );
            let constraints =
                AuthorityConstraintSet::for_approval(&stored, Some(&binding), lifetime).unwrap();
            assert!(constraints.binds_exact_act(), "{lifetime:?}");
            assert!(constraints.covers(&shown), "{lifetime:?}");
            assert!(!constraints.covers(&other), "{lifetime:?}");
        }
        // Running an existing executor's work is not a write and stays
        // unbound.
        let mut run = shown.clone();
        run.scope.action = AuthorityAction::Run;
        assert!(!run.requires_act_binding());
    }
}

#[cfg(test)]
mod slot_binding_tests {
    use super::*;
    use crate::secret_slot::HttpOrigin;

    fn place() -> AuthorityScope {
        AuthorityScope::new(
            AuthorityPlace::SecretSlot {
                workspace_id: "default".into(),
                slot_ref: format!("secret-store/sl_{}", "0a".repeat(16)),
                scope: "ws".into(),
                name: "s3.cairn".into(),
            },
            AuthorityAction::Run,
        )
    }

    fn origin(raw: &str) -> Option<HttpOrigin> {
        Some(HttpOrigin::parse(raw).unwrap())
    }

    fn using(
        consumer: SlotConsumer,
        audience: Option<HttpOrigin>,
        generation: u64,
    ) -> AuthorityRequest {
        AuthorityRequest::new(place(), AuthorityMutation::Update, String::new()).with_slot_use(
            SlotUse {
                consumer,
                audience,
                generation,
            },
        )
    }

    fn bound() -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![AuthorityConstraint::SlotBinding {
            consumer: SlotConsumer::StorageBackend,
            audience: origin("http://s3.bglab.lan:9000"),
            generation: 1,
        }])
    }

    #[test]
    fn only_the_bound_consumer_audience_and_generation_are_covered() {
        let set = bound();
        assert!(set.covers(&using(
            SlotConsumer::StorageBackend,
            origin("http://s3.bglab.lan:9000"),
            1
        )));
        let mcp = SlotConsumer::McpServer {
            canonical_name: "s3".into(),
            fingerprint: McpConfigFingerprint {
                algorithm: "sha256".into(),
                encoding_version: 1,
                digest: "x".into(),
            },
        };
        for refused in [
            using(mcp, origin("http://s3.bglab.lan:9000"), 1),
            using(
                SlotConsumer::StorageBackend,
                origin("http://s3.bglab.lan:9001"),
                1,
            ),
            using(
                SlotConsumer::StorageBackend,
                origin("https://s3.bglab.lan:9000"),
                1,
            ),
            using(SlotConsumer::StorageBackend, None, 1),
            using(
                SlotConsumer::StorageBackend,
                origin("http://s3.bglab.lan:9000"),
                2,
            ),
        ] {
            assert!(!set.covers(&refused), "{refused:?}");
        }
        // A use the broker did not witness matches nothing.
        assert!(!set.covers(&AuthorityRequest::new(
            place(),
            AuthorityMutation::Update,
            String::new()
        )));
    }

    #[test]
    fn an_unbound_grant_covers_no_slot_use_and_an_approval_cannot_mint_one() {
        let request = using(
            SlotConsumer::StorageBackend,
            origin("http://s3.bglab.lan:9000"),
            1,
        );
        assert!(!AuthorityConstraintSet::default().covers(&request));
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: vec![AuthorityMutation::Update]
            }])
            .covers(&request)
        );
        assert!(AuthorityConstraintSet::for_approval(
            &request,
            None,
            AuthorityLifetimeKind::Standing
        )
        .is_err());
    }

    #[test]
    fn a_workspace_grant_is_never_read_as_slot_permission() {
        let grant = AuthorityGrant {
            id: "g".into(),
            scope: AuthorityScope::new(
                AuthorityPlace::Workspace {
                    workspace_id: "default".into(),
                },
                AuthorityAction::Run,
            ),
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace("default"),
            lifetime: AuthorityLifetime::Standing,
            constraints: bound(),
            provenance: AuthorityProvenance::default(),
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        };
        let context = AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            ..Default::default()
        };
        let request = using(
            SlotConsumer::StorageBackend,
            origin("http://s3.bglab.lan:9000"),
            1,
        );
        assert_eq!(
            grant.check(&request, &context, 2),
            Err(GrantMismatch::Scope)
        );
        // The same grant at the slot's own place does cover it.
        let at_place = AuthorityGrant {
            scope: place(),
            ..grant
        };
        assert!(at_place.matches(&request, &context, 2));
        // A slot whose reference changed (deleted and recreated) is another place.
        let recreated = AuthorityRequest {
            scope: AuthorityScope::new(
                AuthorityPlace::SecretSlot {
                    workspace_id: "default".into(),
                    slot_ref: format!("secret-store/sl_{}", "0b".repeat(16)),
                    scope: "ws".into(),
                    name: "s3.cairn".into(),
                },
                AuthorityAction::Run,
            ),
            ..request
        };
        assert_eq!(
            at_place.check(&recreated, &context, 2),
            Err(GrantMismatch::Scope)
        );
    }
}

#[cfg(test)]
mod reach_constraint_tests {
    use super::*;
    use crate::standing_grant::{GrantHolder, HolderFacts};

    fn reach(project: &str, run: &str, widening: &str) -> AuthorityRequest {
        AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExternalAccount {
                    provider: "ssh".into(),
                    account_id: "dev@bgcar".into(),
                },
                AuthorityAction::Run,
            ),
            AuthorityMutation::Update,
            "cite sgpd-rig".into(),
        )
        .with_reach(
            HolderFacts {
                project_id: project.into(),
                run_id: run.into(),
                thread_id: None,
                issue: None,
            },
            widening.into(),
        )
    }

    fn bound(holder: GrantHolder, widening: &str) -> AuthorityConstraintSet {
        AuthorityConstraintSet::new(vec![
            AuthorityConstraint::Holder { holder },
            AuthorityConstraint::Widening {
                fingerprint: widening.into(),
            },
        ])
    }

    fn project(id: &str) -> GrantHolder {
        GrantHolder::Project {
            project_id: id.into(),
        }
    }

    #[test]
    fn a_reach_is_covered_inside_its_holder_at_its_signed_widening_only() {
        let set = bound(project("sgpd"), "w1");
        assert!(set.covers(&reach("sgpd", "run-1", "w1")));
        // Any run of the project, sub-agent tasks included, matches by project.
        assert!(set.covers(&reach("sgpd", "run-2", "w1")));
        assert!(!set.covers(&reach("cairn", "run-1", "w1")));
        assert!(!set.covers(&reach("sgpd", "run-1", "w2")));
        let once = bound(
            GrantHolder::Run {
                project_id: "sgpd".into(),
                run_id: "run-1".into(),
            },
            "w1",
        );
        assert!(once.covers(&reach("sgpd", "run-1", "w1")));
        assert!(!once.covers(&reach("sgpd", "run-2", "w1")));
    }

    /// A reach request that names no holder facts matches no holder, and a set
    /// missing either binding covers no reach at all, however it was minted.
    #[test]
    fn a_reach_needs_both_bindings_and_its_facts() {
        let mut unnamed = reach("sgpd", "run-1", "w1");
        unnamed.facts.holder = None;
        assert!(!bound(project("sgpd"), "w1").covers(&unnamed));
        let request = reach("sgpd", "run-1", "w1");
        assert!(!AuthorityConstraintSet::default().covers(&request));
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::Holder {
                holder: project("sgpd")
            }])
            .covers(&request)
        );
        assert!(
            !AuthorityConstraintSet::new(vec![AuthorityConstraint::Widening {
                fingerprint: "w1".into()
            }])
            .covers(&request)
        );
    }

    #[test]
    fn acting_thread_never_covers_a_reach_and_holder_never_covers_a_queue_move() {
        let thread_only = AuthorityConstraintSet::new(vec![AuthorityConstraint::ActingThread {
            thread_id: "t".into(),
        }]);
        assert!(!thread_only.covers(&reach("sgpd", "run-1", "w1")));
        let queue = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExecutionQueue {
                    workspace_id: "default".into(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            "move".into(),
        )
        .with_acting_thread("t");
        assert!(!bound(project("sgpd"), "w1").covers(&queue));
    }

    /// A model account's use at the same place is not a reach: a reach grant
    /// never covers it, and the grants that do cover it never cover a reach.
    #[test]
    fn a_reach_grant_and_a_model_account_grant_never_cover_each_other() {
        let model_use = AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::ExternalAccount {
                    provider: "ssh".into(),
                    account_id: "dev@bgcar".into(),
                },
                AuthorityAction::Run,
            ),
            AuthorityMutation::Update,
            "use".into(),
        );
        assert!(!model_use.requires_reach_binding());
        assert!(!bound(project("sgpd"), "w1").covers(&model_use));
        assert!(AuthorityConstraintSet::default().covers(&model_use));
        assert!(!AuthorityConstraintSet::default().covers(&reach("sgpd", "run-1", "w1")));
    }

    #[test]
    fn no_prompt_approval_mints_a_reach_and_the_bindings_round_trip() {
        let request = reach("sgpd", "run-1", "w1");
        for lifetime in [AuthorityLifetimeKind::Once, AuthorityLifetimeKind::Standing] {
            assert!(AuthorityConstraintSet::for_approval(&request, None, lifetime).is_err());
        }
        let set = bound(project("sgpd"), "w1");
        let stored = serde_json::to_string(&set).unwrap();
        let parsed = AuthorityConstraintSet::parse(&stored).unwrap();
        assert_eq!(parsed, set);
        assert_eq!(parsed.holder(), Some(&project("sgpd")));
        assert_eq!(parsed.widening_fingerprint(), Some("w1"));
    }
}

#[cfg(test)]
mod lease_tests {
    use super::*;
    use crate::standing_grant::{GrantHolder, HolderFacts};

    fn place() -> AuthorityPlace {
        AuthorityPlace::Executor {
            runner_device_id: "runner".into(),
            executor_id: "exec".into(),
            device_id: "device".into(),
        }
    }

    fn lease(run: &str, thread: Option<&str>, reason: &str) -> AuthorityRequest {
        AuthorityRequest::new(
            AuthorityScope::new(place(), AuthorityAction::Lease),
            AuthorityMutation::Create,
            "omlx wants studio to itself".into(),
        )
        .with_act(ActDigest::of("executor.lease", |encoder| {
            encoder.field("executor", "exec");
            encoder.field("reason", reason);
        }))
        .with_holder(HolderFacts {
            project_id: "omlx".into(),
            run_id: run.into(),
            thread_id: thread.map(str::to_string),
            issue: None,
        })
    }

    #[test]
    fn a_lease_is_approved_once_or_always_never_for_a_turn_or_session() {
        let request = lease("r1", None, "bench");
        let act = request.bind_act();
        for lifetime in [AuthorityLifetimeKind::Turn, AuthorityLifetimeKind::Session] {
            assert!(
                AuthorityConstraintSet::for_approval(&request, act.as_ref(), lifetime).is_err()
            );
        }
        let once = AuthorityConstraintSet::for_approval(
            &request,
            act.as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap();
        assert!(once.binds_exact_act() && once.holder().is_none());
        assert!(once.covers(&request));
        assert!(
            !once.covers(&lease("r1", None, "another reason")),
            "a Once grant covers exactly the act it showed"
        );
    }

    #[test]
    fn an_always_grant_holds_its_project_or_its_thread() {
        let from_issue = lease("r1", None, "bench");
        let project = AuthorityConstraintSet::for_approval(
            &from_issue,
            None,
            AuthorityLifetimeKind::Standing,
        )
        .unwrap();
        assert_eq!(
            project.holder(),
            Some(&GrantHolder::Project {
                project_id: "omlx".into()
            })
        );
        assert!(project.covers(&lease("r2", None, "another run, another reason")));
        assert!(project.covers(&lease("r3", Some("t"), "a thread in the project")));

        let from_thread = lease("r1", Some("t1"), "bench");
        let thread = AuthorityConstraintSet::for_approval(
            &from_thread,
            None,
            AuthorityLifetimeKind::Standing,
        )
        .unwrap();
        assert_eq!(
            thread.holder(),
            Some(&GrantHolder::Thread {
                project_id: "omlx".into(),
                thread_id: "t1".into()
            })
        );
        assert!(thread.covers(&lease("r2", Some("t1"), "its task")));
        assert!(!thread.covers(&lease("r2", Some("t2"), "another thread")));
        assert!(!thread.covers(&lease("r2", None, "no thread fact")));
    }

    #[test]
    fn standing_capacity_is_machine_and_service_bound_and_denies_unlisted_dimensions() {
        let service = crate::identity::PrincipalRef::Agent {
            node: "cairn://service-principals/55aaf172-091d-4bae-be85-b50403d147e6/d9ce62d3-096f-45b6-bead-8711490cd9f0".into(),
            run_id: None,
        };
        let whole = lease("run-before", Some("t"), "fixture");
        let audience = AuthorityAudience::workspace("default");
        let mut context = AuthorityContext {
            run_id: Some("run-after".into()),
            audience: Some(audience.clone()),
            actor: Some(service.clone()),
            ..Default::default()
        };
        let mut grant = AuthorityGrant {
            id: "g".into(),
            scope: whole.scope.clone(),
            principal: AuthorityPrincipal {
                actor: Some(service),
                ..Default::default()
            },
            audience,
            lifetime: AuthorityLifetime::Standing,
            constraints: AuthorityConstraintSet::for_approval(
                &whole,
                None,
                AuthorityLifetimeKind::Standing,
            )
            .unwrap(),
            provenance: AuthorityProvenance::default(),
            created_at: 0,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        };
        let mut request = whole.clone();
        request.facts.lease_capacity = Some(LeaseCapacity {
            cores: Some(8),
            memory_bytes: None,
        });
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Constraints)
        );
        grant.constraints = AuthorityConstraintSet::new(vec![AuthorityConstraint::LeaseCapacity {
            max_cores: Some(8),
            max_memory_bytes: None,
        }]);
        assert!(grant.check(&request, &context, 1).is_ok());
        assert_eq!(
            grant.check(&whole, &context, 1),
            Err(GrantMismatch::Constraints)
        );
        for capacity in [
            LeaseCapacity {
                cores: Some(9),
                memory_bytes: None,
            },
            LeaseCapacity {
                cores: Some(8),
                memory_bytes: Some(1),
            },
        ] {
            let mut other = request.clone();
            other.facts.lease_capacity = Some(capacity);
            assert_eq!(
                grant.check(&other, &context, 1),
                Err(GrantMismatch::Constraints)
            );
        }
        let mut other_machine = request.clone();
        let AuthorityPlace::Executor { executor_id, .. } = &mut other_machine.scope.place else {
            unreachable!()
        };
        *executor_id = "other".into();
        assert_eq!(
            grant.check(&other_machine, &context, 1),
            Err(GrantMismatch::Scope)
        );
        grant.revoked_at = Some(1);
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Revoked)
        );
        grant.revoked_at = None;
        context.actor = None;
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Principal)
        );
        context.actor = Some(crate::identity::PrincipalRef::Agent {
            node: "cairn://service-principals/55aaf172-091d-4bae-be85-b50403d147e6/39caafa3-5612-4be5-b9fb-f3b8db8db42e".into(),
            run_id: None,
        });
        assert_eq!(
            grant.check(&request, &context, 1),
            Err(GrantMismatch::Principal)
        );
    }

    #[test]
    fn a_standing_lease_grant_needs_a_holder_and_never_crosses_to_a_machine_service() {
        let bare = AuthorityRequest::new(
            AuthorityScope::new(place(), AuthorityAction::Lease),
            AuthorityMutation::Create,
            "s".into(),
        );
        assert!(
            AuthorityConstraintSet::for_approval(&bare, None, AuthorityLifetimeKind::Standing)
                .is_err(),
            "no holder facts, no standing grant"
        );
        let unbound = AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
            modes: vec![AuthorityMutation::Create],
        }]);
        assert!(
            !unbound.covers(&lease("r1", None, "bench")),
            "a grant naming neither the act nor a holder covers no lease"
        );
        assert!(!lease("r1", None, "bench").requires_act_binding());
        assert!(!lease("r1", None, "bench").requires_reach_binding());
        // A machine-service selection stays bound to its exact act at every
        // lifetime; a lease's standing grant names no act and covers none.
        let selection = AuthorityRequest::new(
            AuthorityScope::new(place(), AuthorityAction::Write),
            AuthorityMutation::Update,
            "select".into(),
        )
        .with_act(ActDigest::of("executor.machine_services", |encoder| {
            encoder.field("changes", "1");
        }));
        assert!(selection.requires_act_binding() && !selection.requires_holder_binding());
        let standing = AuthorityConstraintSet::for_approval(
            &lease("r1", None, "bench"),
            None,
            AuthorityLifetimeKind::Standing,
        )
        .unwrap();
        assert!(!standing.covers(&selection));
    }
}

#[cfg(test)]
mod bucket_tests {
    use super::*;
    use crate::bucket_place::{BucketAct, BucketPlace};
    use crate::standing_grant::{GrantHolder, HolderFacts, HolderIssue, ParentThread};

    fn place(path: &[&str]) -> BucketPlace {
        BucketPlace::new(
            "p",
            "t-owner",
            "b",
            path.iter().map(|s| s.to_string()).collect(),
        )
        .unwrap()
    }

    fn node(issue_open: bool, thread: Option<&str>) -> HolderFacts {
        HolderFacts {
            project_id: "p".into(),
            run_id: "r-1".into(),
            thread_id: thread.map(str::to_string),
            issue: Some(HolderIssue {
                issue_id: "i-1".into(),
                resolved: !issue_open,
                parent_thread: Some(ParentThread {
                    thread_id: "t-owner".into(),
                    active: true,
                }),
            }),
        }
    }

    fn ask(at: &BucketPlace, act: BucketAct) -> AuthorityRequest {
        AuthorityRequest::bucket(at, act, node(true, None), String::new()).unwrap()
    }

    fn grant(scope: AuthorityScope, constraints: Vec<AuthorityConstraint>) -> AuthorityGrant {
        AuthorityGrant {
            id: "g".into(),
            scope,
            principal: AuthorityPrincipal::default(),
            audience: AuthorityAudience::workspace("default"),
            lifetime: AuthorityLifetime::Standing,
            constraints: AuthorityConstraintSet::new(constraints),
            provenance: AuthorityProvenance::default(),
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn issue_holder(project: &str) -> AuthorityConstraint {
        AuthorityConstraint::Holder {
            holder: GrantHolder::Issue {
                project_id: project.into(),
                issue_id: "i-1".into(),
                under_thread: Some("t-owner".into()),
            },
        }
    }

    fn context() -> AuthorityContext {
        AuthorityContext {
            audience: Some(AuthorityAudience::workspace("default")),
            run_id: Some("r-1".into()),
            ..Default::default()
        }
    }

    /// A resource place is wired: a bucket grant is matched by segment
    /// containment at its own action, and every other URI exactly.
    #[test]
    fn a_folder_grant_covers_beneath_it_by_whole_segment() {
        let data = grant(
            place(&["data"]).scope(AuthorityAction::Read),
            vec![issue_holder("p")],
        );
        let covers = |path: &[&str], act| data.matches(&ask(&place(path), act), &context(), 2);
        assert!(covers(&["data"], BucketAct::Read));
        assert!(covers(&["data", "x", "y"], BucketAct::Read));
        assert!(!covers(&["database"], BucketAct::Read));
        assert!(!covers(&["dat"], BucketAct::Read));
        assert!(!covers(&[], BucketAct::Read));
        assert!(!covers(&["data", "x"], BucketAct::Create));
        let root = grant(
            place(&[]).scope(AuthorityAction::Read),
            vec![issue_holder("p")],
        );
        assert!(root.matches(&ask(&place(&["a"]), BucketAct::Read), &context(), 2));
        assert_eq!(
            place(&["a", "b"])
                .scope(AuthorityAction::Read)
                .candidate_keys()
                .len(),
            3
        );
        // Any other resource stays exact.
        let other = AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: "cairn://p/cairn/db/issues".into(),
            },
            AuthorityAction::Write,
        );
        let child = AuthorityScope::new(
            AuthorityPlace::Resource {
                canonical_uri: "cairn://p/cairn/db/issues/1".into(),
            },
            AuthorityAction::Write,
        );
        assert!(!other.covers(&child));
        assert_eq!(other.candidate_keys(), vec![other.shorthand()]);
    }

    #[test]
    fn append_covers_create_only_and_never_a_request_stating_no_mutation() {
        let append = grant(
            place(&[]).scope(AuthorityAction::Write),
            vec![
                issue_holder("p"),
                AuthorityConstraint::MutationModes {
                    modes: vec![AuthorityMutation::Create],
                },
            ],
        );
        let at = place(&["f"]);
        assert!(append.matches(&ask(&at, BucketAct::Create), &context(), 2));
        assert!(!append.matches(&ask(&at, BucketAct::Update), &context(), 2));
        assert!(!append.matches(&ask(&at, BucketAct::Delete), &context(), 2));
        let unstated = AuthorityRequest::read(at.scope(AuthorityAction::Write), String::new())
            .with_holder(node(true, None));
        assert!(!append.matches(&unstated, &context(), 2));
    }

    #[test]
    fn a_bucket_grant_binds_a_holder_in_the_places_project() {
        let at = place(&["f"]);
        // A standing grant that names no holder covers no bucket act.
        let unbound = grant(at.scope(AuthorityAction::Read), vec![]);
        assert!(!unbound.matches(&ask(&at, BucketAct::Read), &context(), 2));
        // A holder in another project covers nothing here.
        let foreign = grant(at.scope(AuthorityAction::Read), vec![issue_holder("q")]);
        assert!(!foreign.matches(&ask(&at, BucketAct::Read), &context(), 2));
        // An asker from another project is not covered either.
        let mut elsewhere = node(true, None);
        elsewhere.project_id = "q".into();
        let request = AuthorityRequest::read(at.scope(AuthorityAction::Read), String::new())
            .with_holder(elsewhere);
        let held = grant(at.scope(AuthorityAction::Read), vec![issue_holder("p")]);
        assert!(!held.matches(&request, &context(), 2));
        // A lapsed grant covers nothing.
        let mut lapsed = held.clone();
        lapsed.lapsed_at = Some(1);
        assert_eq!(
            lapsed.check(&ask(&at, BucketAct::Read), &context(), 2),
            Err(GrantMismatch::Lapsed)
        );
        assert_eq!(lapsed.status(2), "lapsed");
    }

    #[test]
    fn an_approval_binds_the_asking_issue_or_thread_and_never_the_project() {
        let at = place(&["f"]);
        let holder_of = |facts: HolderFacts, lifetime| {
            let request =
                AuthorityRequest::bucket(&at, BucketAct::Read, facts, String::new()).unwrap();
            let act = request.bind_act();
            AuthorityConstraintSet::for_approval(&request, act.as_ref(), lifetime)
                .map(|set| set.holder().cloned())
        };
        assert!(matches!(
            holder_of(node(true, None), AuthorityLifetimeKind::Standing),
            Ok(Some(GrantHolder::Issue {
                under_thread: None,
                ..
            }))
        ));
        assert!(matches!(
            holder_of(node(false, Some("t-ui")), AuthorityLifetimeKind::Standing),
            Ok(Some(GrantHolder::Thread { .. }))
        ));
        assert!(holder_of(node(false, None), AuthorityLifetimeKind::Standing).is_err());
        for lifetime in [AuthorityLifetimeKind::Turn, AuthorityLifetimeKind::Session] {
            assert!(matches!(
                holder_of(node(true, None), lifetime),
                Ok(Some(GrantHolder::Run { .. }))
            ));
        }
        // Once binds the act; a read states no mutation to narrow.
        let request = ask(&at, BucketAct::Read);
        let once = AuthorityConstraintSet::for_approval(
            &request,
            request.bind_act().as_ref(),
            AuthorityLifetimeKind::Once,
        )
        .unwrap();
        assert!(once.binds_exact_act());
        assert!(!once
            .constraints
            .iter()
            .any(|c| matches!(c, AuthorityConstraint::MutationModes { .. })));
    }
}
