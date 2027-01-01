use cairn_uri::ResourceKind;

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

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChangeItem {
    pub target: String,
    pub mode: ChangeMode,
    #[serde(default)]
    pub payload: Option<serde_json::Value>,
}

impl ChangeMode {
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

pub fn payload_keys_are_schema_resolved(kind: ResourceKind) -> bool {
    matches!(
        kind,
        ResourceKind::NodeArtifact
            | ResourceKind::TaskArtifact
            | ResourceKind::ThreadDbTable
            | ResourceKind::ThreadDbRow
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyType {
    Str,
    Bool,
    Int,
    Float,
    Duration,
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
            KeyType::Duration => "duration string or int (ms)",
            KeyType::Array(_) => "array",
            KeyType::Object => "object",
            KeyType::Any => "any JSON value",
        }
    }

    pub fn admits(self, value: &serde_json::Value) -> bool {
        use serde_json::Value;
        match (self, value) {
            // WHY: a patch clears a key by sending it as null, so null fits every type.
            (_, Value::Null) | (KeyType::Any, _) => true,
            (KeyType::Str, Value::String(_)) | (KeyType::Bool, Value::Bool(_)) => true,
            (KeyType::Int, Value::Number(n)) => n.is_i64() || n.is_u64(),
            (KeyType::Float, Value::Number(_)) => true,
            (KeyType::Duration, Value::String(_) | Value::Number(_)) => true,
            (KeyType::Array(_), Value::Array(_)) | (KeyType::Object, Value::Object(_)) => true,
            _ => false,
        }
    }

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

    pub fn describe(self) -> String {
        match self {
            KeyType::Str => "a string".into(),
            KeyType::Bool => "a boolean".into(),
            KeyType::Int => "an integer".into(),
            KeyType::Float => "a number".into(),
            KeyType::Duration => "a duration string or integer milliseconds".into(),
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
            KeyType::Duration => "duration strings or integers",
            KeyType::Array(_) => "arrays",
            KeyType::Object => "objects",
            KeyType::Any => "values",
        }
    }
}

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

#[derive(Debug, Clone, Copy)]
pub struct KeySpec {
    pub key: &'static str,
    pub aliases: &'static [&'static str],
    pub ty: KeyType,
    note: &'static str,
    pub nested: Option<NestedKeys>,
}

pub fn object_shape<'a>(keys: impl IntoIterator<Item = &'a KeySpec>) -> String {
    let keys: Vec<String> = keys
        .into_iter()
        .map(|spec| format!("{}?", spec.key))
        .collect();
    format!("{{{}}}", keys.join(", "))
}

#[derive(Debug, Clone, Copy)]
pub struct NestedKeys {
    pub keys: &'static [KeySpec],
    pub absent_is_empty: bool,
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

    pub fn satisfied_by<'a>(&self, mut keys: impl Iterator<Item = &'a str>) -> bool {
        keys.any(|present| present == self.key || self.aliases.contains(&present))
    }

    pub fn display(&self) -> String {
        if self.note.is_empty() {
            format!("{}({})", self.key, self.ty.as_str())
        } else {
            format!("{}({}, {})", self.key, self.ty.as_str(), self.note)
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MutationSpec {
    pub mode: ChangeMode,
    pub required: &'static [KeySpec],
    pub optional: &'static [KeySpec],
    pub authority: Authority,
    pub label: &'static str,
    pub example: &'static str,
}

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

pub const OPERATOR_WAIT_CLAUSE: &str = " waits for the operator's approval (unless a grant already covers it), suspending your turn until they answer";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Authority {
    Anyone,
    OperatorApproval {
        when: &'static str,
        after: &'static str,
    },
    OperatorOnly,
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
    pub fn full_label(&self) -> String {
        format!("{}{}", self.label, self.authority.action().label_clause())
    }

    pub fn accepted_keys_display(&self) -> Option<String> {
        accepted_keys_display(self.required, self.optional)
    }

    pub fn accepts_key(&self, key: &str) -> bool {
        self.required
            .iter()
            .chain(self.optional.iter())
            .any(|spec| spec.key == key || spec.aliases.contains(&key))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RunTargetSpec {
    pub kind: ResourceKind,
    pub label: &'static str,
    pub required: &'static [KeySpec],
    pub optional: &'static [KeySpec],
    pub example: &'static str,
}

impl RunTargetSpec {
    pub fn accepted_keys_display(&self) -> Option<String> {
        accepted_keys_display(self.required, self.optional)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ProjectionSpec {
    pub key: &'static str,
    pub values: &'static str,
}

#[derive(Debug, Clone, Copy)]
pub struct RelatedSpec {
    pub label: &'static str,
    pub kind: ResourceKind,
    pub actions: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct CrossActionSpec {
    pub kind: ResourceKind,
    pub mode: ChangeMode,
    pub label: &'static str,
    pub presentation: Option<CrossActionPresentation>,
}

#[derive(Debug, Clone, Copy)]
pub struct CrossActionPresentation {
    pub target: &'static str,
    pub keys: &'static [&'static str],
    pub warning: Option<&'static str>,
    pub example: &'static str,
}

#[derive(Debug, Clone, Copy)]
pub struct ResourceContract {
    pub kind: ResourceKind,
    pub uri_template: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub read_projections: &'static [ProjectionSpec],
    pub related: &'static [RelatedSpec],
    pub cross_actions: &'static [CrossActionSpec],
    pub mutations: &'static [MutationSpec],
}

impl ResourceContract {
    pub fn mutation(&self, mode: ChangeMode) -> Option<&'static MutationSpec> {
        self.mutations.iter().find(|spec| spec.mode == mode)
    }
}
