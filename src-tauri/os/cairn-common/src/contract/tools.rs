use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const DESCRIPTION: KeySpec = KeySpec::new("description", KeyType::Str, "one-line summary");
const COMMAND: KeySpec = KeySpec::new(
    "command",
    KeyType::Str,
    "shell command; mutually exclusive with code and interpreter",
);
const CODE: KeySpec = KeySpec::new("code", KeyType::Str, "inline code; requires interpreter");
const INTERPRETER: KeySpec = KeySpec::new("interpreter", KeyType::Str, "ordinary run interpreter");
const PARAMS: KeySpec = KeySpec::new(
    "params",
    KeyType::Object,
    "parameter names mapped to {type, required?, default?}; types: string, number, boolean, json",
);
const DEFAULTS: KeySpec = KeySpec::new(
    "defaults",
    KeyType::Object,
    "executor, grants, timeout, admission, pinned_metrics; timeout accepts a duration string (e.g. \"15m\" or \"90s\") or integer milliseconds",
);

const CREATE_FIELDS: &[KeySpec] = &[COMMAND, CODE, INTERPRETER, PARAMS, DEFAULTS];
const PATCH_FIELDS: &[KeySpec] = &[DESCRIPTION, COMMAND, CODE, INTERPRETER, PARAMS, DEFAULTS];

const MUTATIONS: &[MutationSpec] = &[
    MutationSpec {
        mode: ChangeMode::Create,
        required: &[DESCRIPTION],
        optional: CREATE_FIELDS,
        authority: Authority::Anyone,
        label: "create a tool definition",
        example: r#"write({changes:[{target:"cairn:~/tools/probe",mode:"create",payload:{description:"Print the current directory",command:"pwd",defaults:{timeout:"90s"}}}]})"#,
    },
    MutationSpec {
        mode: ChangeMode::Patch,
        required: &[],
        optional: PATCH_FIELDS,
        authority: Authority::Anyone,
        label: "revise a tool definition",
        example: r#"write({changes:[{target:"cairn:~/tools/probe",mode:"patch",payload:{description:"Print the checkout directory"}}]})"#,
    },
    MutationSpec {
        mode: ChangeMode::Delete,
        required: &[],
        optional: &[],
        authority: Authority::Anyone,
        label: "delete a tool definition",
        example: r#"write({changes:[{target:"cairn:~/tools/probe",mode:"delete"}]})"#,
    },
];

pub(crate) const THREAD_TOOL_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadTool,
    uri_template: "cairn://p/{project}/t/{name}/tools/{tool}",
    name: "Thread tool",
    description: "A stored run definition and invocation example. Only the owning home can create, edit, or delete it",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: MUTATIONS,
};

pub(crate) const THREAD_TOOLS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadTools,
    uri_template: "cairn://p/{project}/t/{name}/tools",
    name: "Thread tools",
    description: "The tools owned by this thread, with their parameters and run defaults",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_TOOL_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeTool,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/tools/{tool}",
    name: "Node tool",
    description: "A stored run definition and invocation example. Only the owning home can create, edit, or delete it",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: MUTATIONS,
};

pub(crate) const NODE_TOOLS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeTools,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/tools",
    name: "Node tools",
    description: "The tools owned by this node, with their parameters and run defaults",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
