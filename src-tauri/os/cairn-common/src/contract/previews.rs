use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub const PREVIEW_LIVE_RETIRED: &str = "cairn:~/preview no longer runs a live preview (tenet 1565): routes, wait and action are retired, and so are modes create and patch. Publish screenshots of component scenes instead: commit the change, write a scene under $TMPDIR (or proto/) and run `bun run screenshot <scene.tsx> --publish`, or write mode replace {screenshots:[{label, scene?, state?, theme?, viewport?:{width,height}, pngBase64 | imageUri}]}.";

pub const PREVIEW_RETIRED_KEYS: &[&str] = &["routes", "wait", "action"];

const PREVIEW_SCREENSHOTS: KeySpec = KeySpec::new(
    "screenshots",
    KeyType::Array(&KeyType::Object),
    "[{label, scene?, state?, theme?:\"light\"|\"dark\", viewport?:{width,height}, pngBase64 | imageUri}] in gallery order, at least one. pngBase64 is the raw base64 of a PNG or WebP of at most 15 MiB (a leading data:image/png;base64, is stripped); imageUri is an image already stored on this issue (cairn://p/P/N/images/K). Cairn stamps the branch head's commit; a client commit is refused",
);
const PREVIEW_IDS: KeySpec = KeySpec::new(
    "ids",
    KeyType::Array(&KeyType::Str),
    "the ids of the entries to remove, as a read lists them; omit to clear the gallery (an empty list is refused)",
);

const PREVIEW_PROJECTIONS: &[ProjectionSpec] = &[ProjectionSpec {
    key: "format",
    values: "json for the PreviewCard {branch, issueNumber, headCommitId, screenshots} (absent = Markdown)",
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
                mode: ChangeMode::Replace,
                required: &[PREVIEW_SCREENSHOTS],
                optional: &[],
                authority: Authority::Anyone,
                label: "publish this branch's preview screenshots, replacing the gallery (earlier images stay readable)",
                example: concat!(
                    "write({changes:[{target:\"",
                    $target,
                    "\",mode:\"replace\",payload:{screenshots:[{label:\"Review, empty\",scene:\"ReviewPanel\",state:\"empty\",theme:\"dark\",viewport:{width:1280,height:800},pngBase64:\"iVBORw0KGgo...\"}]}}]}) | from a shell: bun run screenshot <scene.tsx> --publish"
                ),
            },
            MutationSpec {
                mode: ChangeMode::Append,
                required: &[PREVIEW_SCREENSHOTS],
                optional: &[],
                authority: Authority::Anyone,
                label: "add preview screenshots after the gallery's existing ones",
                example: concat!(
                    "write({changes:[{target:\"",
                    $target,
                    "\",mode:\"append\",payload:{screenshots:[{label:\"Review, error\",imageUri:\"cairn://p/PROJECT/NUMBER/images/3\"}]}}]}) | from a shell: bun run screenshot <scene.tsx> --publish --append"
                ),
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[PREVIEW_IDS],
                authority: Authority::Anyone,
                label: "remove preview screenshots from the gallery: all, or those named by id (the images stay readable)",
                example: concat!(
                    "all: write({changes:[{target:\"",
                    $target,
                    "\",mode:\"delete\"}]}) | some: write({changes:[{target:\"",
                    $target,
                    "\",mode:\"delete\",payload:{ids:[\"ID\"]}}]})"
                ),
            },
        ]
    };
}

pub(crate) const NODE_PREVIEW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodePreview,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/preview",
    name: "Preview screenshots",
    description: "The PR Preview Screenshots of this node's branch: labelled captures of component scenes, shown on the PR card. A read lists each with its image, scene, state, theme, viewport, the commit it was published at and whether that is still the branch head. Publish them with `bun run screenshot <scene.tsx> --publish` from a committed tree, or a replace or append write carrying pngBase64 or an imageUri already on this issue; Cairn stamps the branch head's commit, and the reply gives each entry's id, image URI and a ![label](uri) line to paste into a PR body. A gallery belongs to the branch, so a delegated task's cairn:~/preview is its owning node's. Screenshots are evidence for the reviewer and never gate a merge.",
    read_projections: PREVIEW_PROJECTIONS,
    related: PREVIEW_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: preview_mutations!("cairn:~/preview"),
};

pub(crate) const ISSUE_PREVIEW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::IssuePreview,
    uri_template: "cairn://p/{project}/{number}/preview",
    name: "Issue preview screenshots",
    description: "The preview screenshots of the issue's current branch: the branch of its most recent execution that has one. Reads and writes exactly as a node's cairn:~/preview does.",
    read_projections: PREVIEW_PROJECTIONS,
    related: PREVIEW_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: preview_mutations!("cairn://p/PROJECT/NUMBER/preview"),
};

const PROJECT_PREVIEWS_PROJECTIONS: &[ProjectionSpec] = &[ProjectionSpec {
    key: "format",
    values: "json for [{branch, issueNumber, count, newestAt, stale}] (absent = Markdown)",
}];

pub(crate) const PROJECT_PREVIEWS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectPreviews,
    uri_template: "cairn://p/{project}/previews",
    name: "Project preview screenshots",
    description: "Every branch of this project with preview screenshots, most recently published first: branch, issue, how many, when, and how many were taken at a commit other than the branch head. Publish or remove them at the node's cairn:~/preview or the issue's /preview.",
    read_projections: PROJECT_PREVIEWS_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
