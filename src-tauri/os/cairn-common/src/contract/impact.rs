use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const LIMIT: ProjectionSpec = ProjectionSpec {
    key: "limit",
    values: "ranked files to return (default 20, maximum 100)",
};

const SYMBOLS: ProjectionSpec = ProjectionSpec {
    key: "symbols",
    values: "up to 32 comma-separated identifiers to rank from; a revision also supplies identifiers from its edited lines",
};

const PROFILE: ProjectionSpec = ProjectionSpec {
    key: "profile",
    values: "check (default) for code impact or explore for code and institutional context",
};

const FORMAT_JSON: ProjectionSpec = ProjectionSpec {
    key: "format",
    values: "json for the structured answer, whose state is ready, warming or unavailable (absent = Markdown)",
};

pub(crate) const PROJECT_IMPACT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectImpact,
    uri_template: "cairn://p/{project}/impact",
    name: "Change impact",
    description: "Files likely to be affected by a change, ranked by co-change on the default branch, imports, and symbol references, each with its reasons (read-only). Name files, symbols, or a revision whose change since it forked from the default branch is used; a bare read from a node uses its branch. A revision also reports broken imports and calls it can prove in Rust and TypeScript. The first read of a project starts building its graph and answers that it is warming",
    read_projections: &[
        ProjectionSpec {
            key: "files",
            values: "comma-separated repository paths to rank from (a path containing a comma cannot be named); with to, only those files of its change",
        },
        ProjectionSpec {
            key: "to",
            values: "revision whose change is ranked: branch, commit or change id, or node URI (default: the calling node's branch when neither files nor symbols is supplied)",
        },
        SYMBOLS,
        PROFILE,
        LIMIT,
        FORMAT_JSON,
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_IMPACT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeImpact,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/impact",
    name: "Node change impact",
    description: "Files likely to be affected by what this node's branch changed against its base, ranked with reasons, plus the broken imports and calls it can prove in Rust and TypeScript (read-only). A delegated task's home-relative impact is its owning node's",
    read_projections: &[
        ProjectionSpec {
            key: "files",
            values: "comma-separated repository paths: rank only from these files of the branch's change",
        },
        SYMBOLS,
        PROFILE,
        LIMIT,
        FORMAT_JSON,
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
