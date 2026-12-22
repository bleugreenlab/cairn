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
    "what the statement rests on, shown collapsed beneath it: why, in the terms it was argued; the alternatives ruled out, so a yes records the rejection; the downsides knowingly accepted and what would warrant revisiting it, so a priced-in cost is not mistaken for new evidence; and the canonical cairn://p/... URIs where it was argued; as long as the argument needs",
);
const TENET_SUPERSEDES: KeySpec = KeySpec::new(
    "supersedes",
    KeyType::Any,
    "the approved tenets this one replaces once approved: one number, or a list such as [1355, 1431] naming every rule it ends, including one that existed only to work around what it replaces; each must be approved and still in force, and one that is not refuses the whole proposal",
);
const TENET_PARENT: KeySpec = KeySpec::new(
    "parent",
    KeyType::Any,
    "the approved tenet this one sits under, by number (1555) or canonical URI, in this project only; a strict tree, so a cycle is refused. On a patch it files or re-files the tenet at once, by any thread in the project, and clears its review mark; null unfiles it. Not with root, and never on a Root",
);
const TENET_ROOT: KeySpec = KeySpec::new(
    "root",
    KeyType::Bool,
    "true places the tenet at the top of the tree as a Root, read in every run's orientation; on an approved tenet, true or false goes to the operator as a revision with the same statement (needs reason), and its place stands until he answers. Not with parent",
);
const TENET_GOVERNS: KeySpec = KeySpec::new(
    "governs",
    KeyType::Any,
    "what the tenet governs, as a list of {kind, target} with kind uri (a cairn:// address), path, crate or symbol, at most 12; for display and blast-radius queries (?governs=), never retrieval ranking; replaces the whole list, [] clears it",
);
const TENET_BOUNDARY_WITH: KeySpec = KeySpec::new(
    "boundary_with",
    KeyType::Any,
    "the tenets this one balances (shown as Balances #N on both sides): a number or URI, {tenet, note} with a one-line note, or a list of up to 4; approved or pending tenets of this project; replaces every pair this tenet is in, [] clears them",
);
const TENET_REVIEWED: KeySpec = KeySpec::new(
    "reviewed",
    KeyType::Bool,
    "true: this approved tenet still holds as written after its parent was superseded or reworded; clears its review mark. Any thread in the project",
);
const TENET_PLACE_REASON: KeySpec = KeySpec::new(
    "reason",
    KeyType::Str,
    "one line on why; required for a Root change on an approved tenet, which goes to the operator with it",
);
const TENET_WITHDRAW: KeySpec = KeySpec::new(
    "withdraw",
    KeyType::Bool,
    "true; the proposing thread only, while the tenet awaits a verdict, or while a rewording, Root change or retirement of the approved tenet awaits one (which withdraws only that change); the thread that asked for the waiting change may withdraw it too",
);
const TENET_RETIRE: KeySpec = KeySpec::new(
    "retire",
    KeyType::Bool,
    "true asks the operator to end an approved tenet that nothing replaces: an obsolete rule, or a finished report, measurement or diagnosis that was never a rule. Any thread in the project; needs reason, and goes alone in its patch. The tenet stays in force until he answers; a yes retires it and unfiles its direct children for review. When a different rule replaces it, propose that one with supersedes instead",
);
const TENET_RETIRE_REASON: KeySpec = KeySpec::new(
    "reason",
    KeyType::Str,
    "one line on why it no longer belongs among the rules in force (at most 300 characters); the operator reads it before answering",
);
const TENET_DISMISS: KeySpec = KeySpec::new(
    "dismiss",
    KeyType::Object,
    "{source, reason}: record that the evidence row from source (its URI, as the Evidence section lists it) misreads the work, and why the tenet stands; the proposing thread only, once per row. The row stays on the record with your reason; a dismissed contradiction no longer counts toward the contradiction wake, and a dismissed retirement no longer wakes the thread",
);
const TENET_REASON: KeySpec = KeySpec::new(
    "reason",
    KeyType::Str,
    "one line on why the tenet changes (at most 300 characters), kept with the revision",
);
const TENET_AMEND_STATEMENT: KeySpec = KeySpec::new(
    "statement",
    KeyType::Str,
    "the reworded statement (at most 250 characters): applies at once while the tenet awaits its verdict; on an approved tenet it waits for the operator's answer on the same number, with the approved wording in force until he gives it, and rewording again replaces the waiting one",
);
const TENET_AMEND_RATIONALE: KeySpec = KeySpec::new(
    "rationale",
    KeyType::Str,
    "the whole rationale, replaced; applies at once on any tenet not withdrawn, and the diff against the revision before it shows every removed line",
);
const TENET_ADDITION: KeySpec = KeySpec::new(
    "addition",
    KeyType::Str,
    "a paragraph appended to the rationale, such as a correction, a new case or a citation; applies at once, like rationale, which it cannot accompany",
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
    description: "The statements of how a project does things that its threads put to the operator, and the yes/no verdicts given, newest first; a thread proposes and amends its own tenets in place, and only the operator answers a proposal or a rewording",
    read_projections: &[
        ProjectionSpec {
            key: "status",
            values: "proposed|approved|declined|withdrawn|superseded|retired, pending (proposals, rewordings and retirements awaiting a verdict, oldest first), or log (approved, declined, superseded, and retired)",
        },
        ProjectionSpec { key: "thread", values: "a thread name: only the tenets that thread proposed" },
        ProjectionSpec { key: "slug", values: "a migrated ruling's slug" },
        ProjectionSpec { key: "search", values: "case-insensitive statement substring" },
        ProjectionSpec { key: "parent", values: "N (the approved tenets filed directly under #N), root (the approved Roots), or unfiled (approved tenets under no parent and not a Root)" },
        ProjectionSpec { key: "governs", values: "a target or kind:target (uri, path, crate, symbol): the approved tenets that govern it, a path or address also matching tenets that govern an enclosing one; the blast-radius query" },
        ProjectionSpec { key: "needs_review", values: "true: approved tenets whose parent was superseded or reworded since they were last reviewed" },
        ProjectionSpec { key: "view", values: "tree: one level of the tenet tree without rationales (parent=root by default, N, or unfiled), each node with its descendant, contradicted and need-review counts" },
        ProjectionSpec { key: "offset", values: "N matching tenets skipped (a page's footer names the next page)" },
        ProjectionSpec { key: "limit", values: "N (default 50, max 200)" },
        ProjectionSpec { key: "format", values: "json for the full projection" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[TENET_STATEMENT],
        optional: &[
            TENET_RATIONALE,
            TENET_SUPERSEDES,
            TENET_PARENT,
            TENET_ROOT,
            TENET_GOVERNS,
            TENET_BOUNDARY_WITH,
        ],
        authority: Authority::Anyone,
        label: "propose a tenet (threads only)",
        example: "write({changes:[{target:\"cairn:@/tenets\",mode:\"append\",payload:{statement:\"Releases ship from main only.\",rationale:\"Why: ... Rejected: release branches, because ... Accepted: hotfixes wait for main. Revisit if ... Argued at cairn://p/PROJECT/N.\",parent:1555,governs:[{kind:\"path\",target:\"scripts/release\"}]}}]})",
    }],
};

pub(crate) const PROJECT_TENET_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectTenet,
    uri_template: "cairn://p/{project}/tenets/{number}",
    name: "Tenet",
    description: "One tenet by number (a migrated ruling's slug is an alias): its place in the tree (Root, or its parent breadcrumb, children and subtree health), what it governs and balances, any review its parent's change asks of it, its statement and rationale in force, the revision the verdict answered and the amendments since as diffs, any rewording awaiting the operator, the verdict and who gave it, what it supersedes or was superseded by, what it gates, and the evidence judged against it. The proposing thread amends it in place: a rationale change applies at once, a statement change applies at once while pending and goes to the operator as a rewording once approved; a different rule replacing it is a successor with supersedes. Any thread may ask the operator to retire an approved tenet that nothing replaces. The proposing thread may also dismiss an evidence row that misreads the work. A rule an approved tenet ended but did not name is added to it by the operator in the desktop app's Tenets tab, never by an agent",
    read_projections: &[
        ProjectionSpec { key: "format", values: "json for the full projection" },
        ProjectionSpec {
            key: "revision",
            values: "N: that revision's statement and rationale whole, as they read then",
        },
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
            label: "withdraw an unanswered proposal or rewording",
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
            required: &[TENET_REASON],
            optional: &[TENET_AMEND_STATEMENT, TENET_AMEND_RATIONALE, TENET_ADDITION],
            label: "amend the tenet in place",
            authority: Authority::ProposingThread,
            example: "write({changes:[{target:\"cairn:@/tenets/1482\",mode:\"patch\",payload:{addition:\"The scheduled-measurement issue is cairn/8248, not cairn/8247.\",reason:\"wrong issue number\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[
                TENET_PARENT,
                TENET_ROOT,
                TENET_GOVERNS,
                TENET_BOUNDARY_WITH,
                TENET_REVIEWED,
                TENET_PLACE_REASON,
            ],
            label: "place or annotate the tenet: file it under a parent, ask for a Root, set what it governs and balances, or record its review",
            authority: Authority::Anyone,
            example: "write({changes:[{target:\"cairn:@/tenets/1561\",mode:\"patch\",payload:{parent:1557,governs:[{kind:\"crate\",target:\"cairn-fleet\"}]}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[TENET_RETIRE, TENET_RETIRE_REASON],
            optional: &[],
            label: "ask the operator to retire an approved tenet that nothing replaces",
            authority: Authority::Anyone,
            example: "write({changes:[{target:\"cairn:@/tenets/562\",mode:\"patch\",payload:{retire:true,reason:\"a finished measurement from November, not a rule\"}}]})",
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
