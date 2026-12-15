//! Branch preview contracts: a node's `cairn:~/preview`, an issue's
//! `cairn://p/{project}/{number}/preview`, and the project's
//! `cairn:@/previews`. The service behind them is cairn-core
//! `previews::lifecycle`; `docs/previews.md` is the design.

use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const PREVIEW_ROUTES: KeySpec = KeySpec::new(
    "routes",
    KeyType::Array(&KeyType::Object),
    "[{path, label}]: the app paths the preview opens on, path starting with `/`; absent keeps the preview's routes (a new preview opens on `/`)",
);
const PREVIEW_WAIT: KeySpec = KeySpec::new(
    "wait",
    KeyType::Int,
    "seconds to wait for ready or failed (default 300, at most 900; 0 returns at once with the preview building)",
);
const PREVIEW_ACTION: KeySpec = KeySpec::new(
    "action",
    KeyType::Str,
    "restart: stop the preview and start it again from the branch head, keeping its routes; returns at once with it building",
);

const PREVIEW_PROJECTIONS: &[ProjectionSpec] = &[ProjectionSpec {
    key: "format",
    values: "json for the preview as structured data (absent = Markdown)",
}];

const PREVIEW_RELATED: &[RelatedSpec] = &[RelatedSpec {
    label: "project previews",
    kind: ResourceKind::ProjectPreviews,
    actions: false,
}];

macro_rules! preview_mutations {
    ($target:literal) => {
        &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[],
                optional: &[PREVIEW_ROUTES, PREVIEW_WAIT],
                authority: Authority::Anyone,
                label: "start this branch's preview, or join the running one, and wait for it",
                example: concat!(
                    "write({changes:[{target:\"",
                    $target,
                    "\",mode:\"create\",payload:{routes:[{path:\"/\",label:\"home\"}]}}]})"
                ),
            },
            MutationSpec {
                mode: ChangeMode::Replace,
                required: &[],
                optional: &[PREVIEW_ROUTES, PREVIEW_WAIT],
                authority: Authority::Anyone,
                label: "ensure this branch's preview (same as create)",
                example: concat!(
                    "write({changes:[{target:\"",
                    $target,
                    "\",mode:\"replace\",payload:{wait:60}}]})"
                ),
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[PREVIEW_ACTION, PREVIEW_ROUTES, PREVIEW_WAIT],
                authority: Authority::Anyone,
                label: "restart the preview from the branch head, or change its routes",
                example: concat!(
                    "restart: write({changes:[{target:\"",
                    $target,
                    "\",mode:\"patch\",payload:{action:\"restart\"}}]}) | new routes: write({changes:[{target:\"",
                    $target,
                    "\",mode:\"patch\",payload:{routes:[{path:\"/settings\",label:\"settings\"}]}}]})"
                ),
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                authority: Authority::Anyone,
                label: "stop the preview; it leaves nothing running",
                example: concat!(
                    "write({changes:[{target:\"",
                    $target,
                    "\",mode:\"delete\"}]})"
                ),
            },
        ]
    };
}

pub(crate) const NODE_PREVIEW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodePreview,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/preview",
    name: "Branch preview",
    description: "The real Cairn app for this node's branch, served live over a sanitized copy of the operator's data. A read shows its state (building, starting, ready, failed or stopped), URL, routes, runner kind and commit, timings, a failure summary and log with whether the branch or Cairn owns it, the idle deadline, and a log tail; reading it counts as use. Create ensures it and waits for ready or failed; open the URL in cairn:~/browser. A preview belongs to the branch, so a delegated task's cairn:~/preview is its owning node's. It stops after 30 minutes unused, when the branch merges, or when the issue resolves.",
    read_projections: PREVIEW_PROJECTIONS,
    related: PREVIEW_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: preview_mutations!("cairn:~/preview"),
};

pub(crate) const ISSUE_PREVIEW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::IssuePreview,
    uri_template: "cairn://p/{project}/{number}/preview",
    name: "Issue branch preview",
    description: "The live preview of the issue's current branch: the branch of its most recent execution that has one. Reads and writes exactly as a node's cairn:~/preview does.",
    read_projections: PREVIEW_PROJECTIONS,
    related: PREVIEW_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: preview_mutations!("cairn://p/PROJECT/NUMBER/preview"),
};

pub(crate) const PROJECT_PREVIEWS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectPreviews,
    uri_template: "cairn://p/{project}/previews",
    name: "Project previews",
    description: "Every branch preview this project has, live or as it last stood, most recently used first: branch, state, URL, runner kind and issue. Start or stop one at its node's cairn:~/preview or its issue's /preview.",
    read_projections: PREVIEW_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
