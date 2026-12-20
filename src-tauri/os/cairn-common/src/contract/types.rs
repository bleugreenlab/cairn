//! Resource-contract type definitions.
//!
//! The data-free enums and the spec structs the `RESOURCE_CONTRACTS` table is
//! built from. The table itself and the reusable key specs live in sibling
//! modules. `ResourceKind`, the key every contract row carries, lives in
//! `cairn-uri` beside the `CairnResource` grammar it mirrors one-to-one.

use cairn_uri::ResourceKind;

/// Supported operations for the canonical `write` carrier.
///
/// Lives here (not in `cairn-core`) so the contract table and the core
/// dispatcher share one definition. `cairn-core` re-exports it.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ChangeMode {
    Create,
    Append,
    Patch,
    #[serde(rename = "unified_patch")]
    UnifiedPatch,
    Replace,
    Delete,
    Rename,
    Apply,
    Revert,
}

impl ChangeMode {
    /// Every mode, for exhaustive enumeration (parity test).
    pub const ALL: &'static [ChangeMode] = &[
        ChangeMode::Create,
        ChangeMode::Append,
        ChangeMode::Patch,
        ChangeMode::UnifiedPatch,
        ChangeMode::Replace,
        ChangeMode::Delete,
        ChangeMode::Rename,
        ChangeMode::Apply,
        ChangeMode::Revert,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            ChangeMode::Create => "create",
            ChangeMode::Append => "append",
            ChangeMode::Patch => "patch",
            ChangeMode::UnifiedPatch => "unified_patch",
            ChangeMode::Replace => "replace",
            ChangeMode::Delete => "delete",
            ChangeMode::Rename => "rename",
            ChangeMode::Apply => "apply",
            ChangeMode::Revert => "revert",
        }
    }
}

/// True for the kinds whose accepted payload keys come from the addressed
/// artifact's JSON Schema at write time rather than from this table, so the
/// contract gate cannot enumerate them.
///
/// These are not unchecked: the artifact handler closes them against the
/// resolved schema in `reject_undeclared_artifact_keys`. This is the same
/// seam the read side carves when it routes artifact kinds to
/// `artifact_affordance_block` instead of the contract-static block.
///
/// Openness cannot be inferred from an empty key list: artifact `create`
/// enumerates nothing and is open, artifact `patch` enumerates eight keys
/// and is *still* open, and `delete` mutations across the table enumerate
/// nothing while being genuinely closed. It has to be declared by kind.
///
/// Thread database rows are the same seam over a different schema: an
/// append or patch payload is a column map, closed against the live table
/// by the row engine (`resources::db_rows`), which names the table's
/// columns when it refuses one.
pub fn payload_keys_are_schema_resolved(kind: ResourceKind) -> bool {
    matches!(
        kind,
        ResourceKind::NodeArtifact
            | ResourceKind::TaskArtifact
            | ResourceKind::ThreadDbTable
            | ResourceKind::ThreadDbRow
    )
}

/// Rough JSON type of a payload key, for documentation in rejections/affordances
/// and for checking a value before the payload-key normalizer moves it onto a
/// key whose spelling it nearly matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyType {
    Str,
    Bool,
    Int,
    Float,
    /// An array whose elements are of the given type; `Any` when elements
    /// legitimately take more than one shape.
    Array(&'static KeyType),
    Object,
    Any,
}

impl KeyType {
    pub fn as_str(self) -> &'static str {
        match self {
            KeyType::Str => "str",
            KeyType::Bool => "bool",
            KeyType::Int => "int",
            KeyType::Float => "float",
            KeyType::Array(_) => "array",
            KeyType::Object => "object",
            KeyType::Any => "any JSON value",
        }
    }

    /// Whether `value`'s JSON type is this type. Only the outer type is
    /// checked: an array's elements are the handler's to validate. `null`
    /// fits every type, because a patch clears a key by sending it.
    pub fn admits(self, value: &serde_json::Value) -> bool {
        use serde_json::Value;
        match (self, value) {
            (_, Value::Null) | (KeyType::Any, _) => true,
            (KeyType::Str, Value::String(_)) | (KeyType::Bool, Value::Bool(_)) => true,
            (KeyType::Int, Value::Number(n)) => n.is_i64() || n.is_u64(),
            (KeyType::Float, Value::Number(_)) => true,
            (KeyType::Array(_), Value::Array(_)) | (KeyType::Object, Value::Object(_)) => true,
            _ => false,
        }
    }

    /// The scalar element type when this is an array of one scalar type, the
    /// shape in which a lone scalar can mean exactly a one-element array.
    pub fn scalar_items(self) -> Option<KeyType> {
        match self {
            KeyType::Array(item) if item.is_scalar() => Some(*item),
            _ => None,
        }
    }

    fn is_scalar(self) -> bool {
        matches!(
            self,
            KeyType::Str | KeyType::Bool | KeyType::Int | KeyType::Float
        )
    }

    /// The type as a phrase that completes "which takes ...".
    pub fn describe(self) -> String {
        match self {
            KeyType::Str => "a string".into(),
            KeyType::Bool => "a boolean".into(),
            KeyType::Int => "an integer".into(),
            KeyType::Float => "a number".into(),
            KeyType::Object => "an object".into(),
            KeyType::Any => "any JSON value".into(),
            KeyType::Array(KeyType::Any) => "an array".into(),
            KeyType::Array(item) => format!("an array of {}", item.plural()),
        }
    }

    fn plural(self) -> &'static str {
        match self {
            KeyType::Str => "strings",
            KeyType::Bool => "booleans",
            KeyType::Int => "integers",
            KeyType::Float => "numbers",
            KeyType::Array(_) => "arrays",
            KeyType::Object => "objects",
            KeyType::Any => "values",
        }
    }
}

/// The JSON type of a value as a phrase that completes "you sent ...".
pub fn describe_value(value: &serde_json::Value) -> &'static str {
    use serde_json::Value;
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

/// One payload key a mutation reads.
#[derive(Debug, Clone, Copy)]
pub struct KeySpec {
    /// Canonical key name (advertised in examples).
    pub key: &'static str,
    /// Accepted alternate spellings (e.g. snake_case for a camelCase key).
    ///
    /// Every alias advertised here must be honored by the downstream handler or
    /// deserializer, not just by the gate: `satisfied_by` lets an alias clear the
    /// required-key gate, but a handler that only reads the canonical spelling
    /// would then silently drop the field. The dispatch-level
    /// `advertised_aliases_are_honored_by_dispatch` test pins the gate-observable
    /// (required-key) cases; struct-deserialized optional aliases are pinned
    /// individually (see `agent_frontmatter_honors_model_alias_for_tier`).
    pub aliases: &'static [&'static str],
    pub ty: KeyType,
    note: &'static str,
    /// The keys of an object-typed key, where the contract declares them. Only
    /// declared so a key sent one level too high can be moved into the one
    /// object it belongs to; the handler still validates the interior.
    pub nested: Option<NestedKeys>,
}

/// An object's keys the way affordance prose and refusals write them,
/// `{a?, b?}`, every key optional. Refusals render it from the declared keys,
/// and the contract tests hold hand-written prose to the same rendering, so
/// neither can name a key the contract does not declare or omit one it does.
pub fn object_shape<'a>(keys: impl IntoIterator<Item = &'a KeySpec>) -> String {
    let keys: Vec<String> = keys
        .into_iter()
        .map(|spec| format!("{}?", spec.key))
        .collect();
    format!("{{{}}}", keys.join(", "))
}

/// The declared interior of an object-typed payload key.
#[derive(Debug, Clone, Copy)]
pub struct NestedKeys {
    /// Every key the object accepts.
    pub keys: &'static [KeySpec],
    /// Whether a payload without the object means the same as one with an
    /// empty object. When false, sending the object is itself a choice (an
    /// issue filing's `execution` starts a run), so a key is moved into it
    /// only when the caller sent it.
    pub absent_is_empty: bool,
    /// Whether `true` sent for the object is shorthand for an empty one (an
    /// issue filing's `execution: true`), so a key can be moved into it.
    pub true_is_empty: bool,
}

impl KeySpec {
    pub fn note(&self) -> &'static str {
        self.note
    }

    pub(crate) const fn new(key: &'static str, ty: KeyType, note: &'static str) -> Self {
        Self {
            key,
            aliases: &[],
            ty,
            note,
            nested: None,
        }
    }

    /// Declare the keys this object-typed key accepts inside it.
    pub(crate) const fn with_nested(self, keys: &'static [KeySpec], absent_is_empty: bool) -> Self {
        Self {
            nested: Some(NestedKeys {
                keys,
                absent_is_empty,
                true_is_empty: false,
            }),
            ..self
        }
    }

    /// Declare that `true` for this object means an empty one.
    pub(crate) const fn with_true_as_empty(self) -> Self {
        match self.nested {
            Some(nested) => Self {
                nested: Some(NestedKeys {
                    true_is_empty: true,
                    ..nested
                }),
                ..self
            },
            None => self,
        }
    }

    pub(crate) const fn with_aliases(
        key: &'static str,
        aliases: &'static [&'static str],
        ty: KeyType,
        note: &'static str,
    ) -> Self {
        Self {
            key,
            aliases,
            ty,
            note,
            nested: None,
        }
    }

    /// True when `key` or any alias is present among the supplied payload keys.
    pub fn satisfied_by<'a>(&self, mut keys: impl Iterator<Item = &'a str>) -> bool {
        keys.any(|present| present == self.key || self.aliases.contains(&present))
    }

    /// `key(type)` for self-evident keys, `key(type, note)` when the note carries
    /// value guidance (enumerations, defaults). Shared by the affordance blocks
    /// and the system-prompt mutation reference so they never diverge.
    pub fn display(&self) -> String {
        if self.note.is_empty() {
            format!("{}({})", self.key, self.ty.as_str())
        } else {
            format!("{}({}, {})", self.key, self.ty.as_str(), self.note)
        }
    }
}

/// One supported mutation for a resource.
///
/// Editing a `label` or `example` here also changes the affordance blocks
/// rendered on read, which the `affordance_for_*_kind_*` assertion tests in
/// `cairn-resources/src/common.rs` consume verbatim. Those tests surface
/// only at a full `bun run test:rust`, never at `bun run check:rust`, so update
/// them in the same change.
#[derive(Debug, Clone, Copy)]
pub struct MutationSpec {
    pub mode: ChangeMode,
    pub required: &'static [KeySpec],
    pub optional: &'static [KeySpec],
    /// Who may take this action beyond the key gate. The full contract
    /// renders it as a clause after the label; the short form as a tag, or
    /// moves the action out of the list when the reader certainly cannot.
    pub authority: Authority,
    /// Short human label ("create issue", "start terminal"), without the
    /// authority clause.
    pub label: &'static str,
    /// One-line, ready-to-copy `write` call.
    pub example: &'static str,
}

/// ``required `a(str)`; optional `b(bool)` ``, or `None` when nothing is
/// enumerated.
fn accepted_keys_display(required: &[KeySpec], optional: &[KeySpec]) -> Option<String> {
    fn keys(specs: &[KeySpec]) -> String {
        specs
            .iter()
            .map(|k| format!("`{}`", k.display()))
            .collect::<Vec<_>>()
            .join(", ")
    }
    let mut parts: Vec<String> = Vec::new();
    if !required.is_empty() {
        parts.push(format!("required {}", keys(required)));
    }
    if !optional.is_empty() {
        parts.push(format!("optional {}", keys(optional)));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("; "))
    }
}

/// What a gated action's full label says about the wait, word for word. One
/// spelling for every gated action, so an agent learns it once.
pub const OPERATOR_WAIT_CLAUSE: &str = " waits for the operator's approval (unless a grant already covers it), suspending your turn until they answer";

/// Who may take an action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Authority {
    Anyone,
    /// The write can cross a named authority boundary (`cairn-resources`'
    /// `item_authorities`): without a covering grant it raises an operator
    /// card and suspends the calling turn until answered. `when` continues
    /// the label to say which payloads wait (", which", "; a patch touching
    /// ..."); `after` follows the wait clause.
    OperatorApproval {
        when: &'static str,
        after: &'static str,
    },
    /// Never an agent's act: the operator takes it in the desktop app.
    OperatorOnly,
    /// Only the thread that proposed the row (a tenet) takes it.
    ProposingThread,
}

impl Authority {
    pub fn action(self) -> crate::read::ActionAuthority {
        use crate::read::ActionAuthority;
        match self {
            Authority::Anyone => ActionAuthority::Anyone,
            Authority::OperatorApproval { when, after } => ActionAuthority::OperatorApproval {
                when: when.to_string(),
                after: after.to_string(),
            },
            Authority::OperatorOnly => ActionAuthority::OperatorOnly,
            Authority::ProposingThread => ActionAuthority::ProposingThread,
        }
    }
}

impl MutationSpec {
    /// The label as the full contract prints it, authority clause included.
    pub fn full_label(&self) -> String {
        format!("{}{}", self.label, self.authority.action().label_clause())
    }

    /// ``required `a(str)`; optional `b(bool)` `` — the accepted-key list shared
    /// by the read-side affordance block and the write-side unknown-key
    /// rejection, so what a resource advertises and what it enforces cannot
    /// drift. `None` when the mutation enumerates no keys at all.
    pub fn accepted_keys_display(&self) -> Option<String> {
        accepted_keys_display(self.required, self.optional)
    }

    /// True when `key` is the canonical name or a declared alias of any key this
    /// mutation accepts.
    pub fn accepts_key(&self, key: &str) -> bool {
        self.required
            .iter()
            .chain(self.optional.iter())
            .any(|spec| spec.key == key || spec.aliases.contains(&key))
    }
}

/// A resource that is invoked rather than written: a host-executed `run`
/// target, called as `run({commands:[{target, payload:{args_json}}]})`. Its
/// keys are the named arguments `args_json` carries.
///
/// Kept beside [`ResourceContract`] rather than in it because `mutations` are
/// `write` modes; this is the one place a contract kind says it is also a
/// `run` target, so affordances and help can advertise it.
#[derive(Debug, Clone, Copy)]
pub struct RunTargetSpec {
    pub kind: ResourceKind,
    /// Short human label ("answer typed questions").
    pub label: &'static str,
    pub required: &'static [KeySpec],
    pub optional: &'static [KeySpec],
    /// One-line, ready-to-copy `run` call.
    pub example: &'static str,
}

impl RunTargetSpec {
    /// The accepted-argument list, in the same form a mutation's renders.
    pub fn accepted_keys_display(&self) -> Option<String> {
        accepted_keys_display(self.required, self.optional)
    }
}

/// One read-side query projection (`?key=values`).
#[derive(Debug, Clone, Copy)]
pub struct ProjectionSpec {
    pub key: &'static str,
    pub values: &'static str,
}

/// A related resource surfaced from a resource's affordance block.
#[derive(Debug, Clone, Copy)]
pub struct RelatedSpec {
    pub label: &'static str,
    pub kind: ResourceKind,
    pub actions: bool,
}

/// A mutation that lives on ANOTHER resource but takes THIS resource as input.
///
/// Some workflows can't be expressed by a resource's own mutation set: a recipe
/// is the `{recipe}` input to starting an execution, but that `append` mutation
/// lives on the executions resource, not the recipe. A cross-action references
/// the owning `(kind, mode)` so the affordance can render "this resource feeds
/// that mutation over there" using the target's `uri_template` and example —
/// restoring a deliberate hint the contract-derived affordances otherwise drop.
#[derive(Debug, Clone, Copy)]
pub struct CrossActionSpec {
    /// The resource kind that owns the mutation.
    pub kind: ResourceKind,
    /// Which mutation on that kind this resource feeds.
    pub mode: ChangeMode,
    /// Action label framed from this resource's perspective.
    pub label: &'static str,
    pub presentation: Option<CrossActionPresentation>,
}

#[derive(Debug, Clone, Copy)]
pub struct CrossActionPresentation {
    pub target: &'static str,
    pub keys: &'static [&'static str],
    pub example: &'static str,
}

/// The full contract for one resource kind.
#[derive(Debug, Clone, Copy)]
pub struct ResourceContract {
    pub kind: ResourceKind,
    pub uri_template: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub read_projections: &'static [ProjectionSpec],
    pub related: &'static [RelatedSpec],
    /// Mutations on OTHER resources that take this resource as input. Rendered in
    /// this kind's actions section from the target's `uri_template` + example.
    pub cross_actions: &'static [CrossActionSpec],
    pub mutations: &'static [MutationSpec],
}

impl ResourceContract {
    /// Find the spec for a mode, if this resource supports it.
    pub fn mutation(&self, mode: ChangeMode) -> Option<&'static MutationSpec> {
        self.mutations.iter().find(|spec| spec.mode == mode)
    }
}
