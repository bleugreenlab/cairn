use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const NODE_RELEVANT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeRelevant,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/relevant",
    name: "Relevant now",
    description: "Files, issues, tenets, docs and skills that bear on what this node, thread or task is doing now and that it has not opened this session, each with its reason (read-only). Needs no parameters: it reads the assignment, current message, open todos, plan, recent files and branch. Other active work on the same files is listed too",
    read_projections: &[
        ProjectionSpec {
            key: "focus",
            values: "words to weigh above everything else",
        },
        ProjectionSpec {
            key: "kinds",
            values: "comma-separated files, symbols, issues, tenets, docs, skills (default: all)",
        },
        ProjectionSpec {
            key: "files",
            values: "comma-separated repository paths to rank from as well",
        },
        ProjectionSpec {
            key: "symbols",
            values: "up to 32 comma-separated identifiers to rank from as well",
        },
        ProjectionSpec {
            key: "limit",
            values: "items to return (default 20, maximum 100)",
        },
        ProjectionSpec {
            key: "format",
            values: "json for the structured answer, whose state is ready, warming or unavailable (absent = Markdown)",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
