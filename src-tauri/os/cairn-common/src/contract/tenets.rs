//! Tenets resource contracts.
use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

const TENET_STATEMENT: KeySpec = KeySpec::new(
    "statement",
    KeyType::Str,
    "one sentence of how the project does things, as the project's handbook would put it, for the operator to answer yes or no at a glance; no URIs and no reasoning; at most 250 characters",
);
const TENET_RATIONALE: KeySpec = KeySpec::new(
    "rationale",
    KeyType::Str,
    "what the statement rests on, shown collapsed beneath it: why, in the terms it was argued; the alternatives ruled out, so a yes records the rejection; and the canonical cairn://p/... URIs where it was argued; as long as the argument needs",
);
const TENET_SUPERSEDES: KeySpec = KeySpec::new(
    "supersedes",
    KeyType::Any,
    "the approved tenets this one replaces once approved: one number, or a list such as [1355, 1431] naming every rule it ends, including one that existed only to work around what it replaces; each must be approved and still in force, and one that is not refuses the whole proposal",
);
const TENET_WITHDRAW: KeySpec = KeySpec::new(
    "withdraw",
    KeyType::Bool,
    "true; the proposing thread only, while the tenet awaits a verdict",
);
const TENET_DISMISS: KeySpec = KeySpec::new(
    "dismiss",
    KeyType::Object,
    "{source, reason}: record that the evidence row from source (its URI, as the Evidence section lists it) misreads the work, and why the tenet stands; the proposing thread only, once per row. The row stays on the record with your reason; a dismissed contradiction no longer counts toward the contradiction wake, and a dismissed retirement no longer wakes the thread",
);
const TENET_ERRATUM: KeySpec = KeySpec::new(
    "erratum",
    KeyType::Str,
    "a correction to a detail of the rationale, such as a wrong issue number or a stale link (at most 2000 characters); the proposing thread only, on any of its tenets, pending or decided. Append-only, shown beneath the rationale with your thread and the time; it never changes the statement, the rationale as answered, or the verdict",
);
const TENET_VERDICT: KeySpec = KeySpec::new(
    "verdict",
    KeyType::Str,
    "\"yes\", \"no\", or \"your_call\" (approves, recording that the thread was trusted); operator only, given in the desktop app, refused to agents",
);
const TENET_COMMENT: KeySpec = KeySpec::new(
    "comment",
    KeyType::Str,
    "the operator's note beside the verdict",
);

pub(crate) const PROJECT_TENETS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectTenets,
    uri_template: "cairn://p/{project}/tenets",
    name: "Project tenets",
    description: "The statements of how a project does things that its threads put to the operator, and the yes/no verdicts given, newest first; a thread proposes, only the operator answers, and a tenet never changes once proposed",
    read_projections: &[
        ProjectionSpec {
            key: "status",
            values: "proposed|approved|declined|withdrawn|superseded, pending (awaiting a verdict, oldest first), or log (approved, declined, and superseded)",
        },
        ProjectionSpec { key: "thread", values: "a thread name: only the tenets that thread proposed" },
        ProjectionSpec { key: "slug", values: "a migrated ruling's slug" },
        ProjectionSpec { key: "search", values: "case-insensitive statement substring" },
        ProjectionSpec { key: "offset", values: "N matching tenets skipped (a page's footer names the next page)" },
        ProjectionSpec { key: "limit", values: "N (default 50, max 200)" },
        ProjectionSpec { key: "format", values: "json for the full projection" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[TENET_STATEMENT],
        optional: &[TENET_RATIONALE, TENET_SUPERSEDES],
        authority: Authority::Anyone,
        label: "propose a tenet (threads only)",
        example: "write({changes:[{target:\"cairn:@/tenets\",mode:\"append\",payload:{statement:\"Releases ship from main only.\",rationale:\"Why: ... Rejected: release branches, because ... Argued at cairn://p/PROJECT/N.\"}}]})",
    }],
};

pub(crate) const PROJECT_TENET_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectTenet,
    uri_template: "cairn://p/{project}/tenets/{number}",
    name: "Tenet",
    description: "One tenet by number (a migrated ruling's slug is an alias): its statement and rationale, the verdict and who gave it, what it supersedes or was superseded by, what it gates, and the evidence judged against it. Immutable: withdraw and propose again, or propose a successor with supersedes; the proposing thread may dismiss an evidence row that misreads the work, and append an erratum correcting a detail of the rationale without touching the statement or verdict. A rule an approved tenet ended but did not name is added to it by the operator in the desktop app's Tenets tab, never by an agent",
    read_projections: &[
        ProjectionSpec { key: "format", values: "json for the full projection" },
        ProjectionSpec {
            key: "judgement",
            values: "a merged issue's URI: why this tenet was or was not judged against that merge, as JSON (the merge digest's retired terms, both candidate channels, and the decision and input the evidence judge is asked), against the tenets approved when the issue resolved; no judge is called",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[TENET_WITHDRAW],
            optional: &[],
            label: "withdraw an unanswered proposal",
            authority: Authority::ProposingThread,
            example: "write({changes:[{target:\"cairn:@/tenets/3\",mode:\"patch\",payload:{withdraw:true}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[TENET_DISMISS],
            optional: &[],
            label: "dismiss an evidence row that misreads the work: judged, the tenet stands",
            authority: Authority::ProposingThread,
            example: "write({changes:[{target:\"cairn:@/tenets/1144\",mode:\"patch\",payload:{dismiss:{source:\"cairn://p/cairn/5984\",reason:\"conditional tenet; the repo is still private (cairn/4801), so guard refreshes are what it expects\"}}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[TENET_ERRATUM],
            optional: &[],
            label: "append an erratum correcting the rationale: the statement and verdict stand",
            authority: Authority::ProposingThread,
            example: "write({changes:[{target:\"cairn:@/tenets/1482\",mode:\"patch\",payload:{erratum:\"The scheduled-measurement issue is cairn/8248, not cairn/8247.\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[TENET_VERDICT],
            optional: &[TENET_COMMENT],
            label: "answer a proposal",
            authority: Authority::OperatorOnly,
            example: "write({changes:[{target:\"cairn://p/PROJECT/tenets/3\",mode:\"patch\",payload:{verdict:\"yes\",comment:\"...\"}}]})",
        },
    ],
};
