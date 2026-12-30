use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const ISSUE_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Issue,
        uri_template: "cairn://p/{project}/{number}",
        name: "Issue details",
        description: "Issue overview with comments, PR data, execution history, and literal branch/base heads with bounded ahead/behind counts (≥ means capped; unresolved ancestry is unknown). Reading never prepares a branch or acquires a checkout",
        read_projections: NO_PROJECTIONS,
        related: ISSUE_RELATED,
        cross_actions: &[CrossActionSpec {
            kind: ResourceKind::IssueExecutions,
            mode: ChangeMode::Append,
            label: "start execution",
            presentation: Some(CrossActionPresentation {
                target: "cairn://p/{project}/{number}/executions",
                keys: &["deliver", "addons", "review"],
                warning: Some("; replaces the issue's current or queued execution"),
                example: "planned, reviewed PR: write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions\",mode:\"append\",payload:{}}]}) | report instead of a PR: write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions\",mode:\"append\",payload:{deliver:\"report\"}}]}) | mechanical work whose method is already given: write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions\",mode:\"append\",payload:{addons:[],review:false}}]}) | every key, including lifecycle:\"parallel\" to run beside work underway: cairn://help?kind=issue-executions",
            }),
        }],
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    TITLE,
                    KeySpec::new("endorse", KeyType::Bool, "true spends a share of your thread's one unit on this issue; false withdraws it"),
                    KeySpec::new("reason", KeyType::Str, "why, kept with the endorsement"),
                    DESCRIPTION,
                    LABELS,
                    KeySpec::new(
                        "status",
                        KeyType::Str,
                        "record a resolution (merged | closed | done — done means the work succeeded without landing code, as a report-ending execution does; on an issue whose report still waits on its gate, done confirms that report as you, and is refused naming who may confirm when you may not): work still live on the issue is stopped, work that never started is cancelled (reopening picks both back up), and the reply names that work and the branches retired; to MERGE a PR, patch its create-pr artifact with action:\"merge\" instead — status:merged with an open PR is refused",
                    ),
                    KeySpec::with_aliases(
                        "duplicate_of",
                        &["duplicateOf", "duplicate"],
                        KeyType::Str,
                        "close this issue as a duplicate of an earlier issue of its project, by address (cairn://p/PROJECT/N) or number (N or #N): recorded with the closure and shown on both issues' reads; status may be omitted, or \"closed\"",
                    ),
                    KeySpec::with_aliases(
                        "fixedBy",
                        &["fixed_by"],
                        KeyType::Array(&KeyType::Str),
                        "on a main incident's issue (an open no-verdict, or a lane failure with compiler diagnostics): the issues that fix it, by address or PROJECT/N, replacing the current links ([] clears). Their queued work leads the run queue while the incident is open. Written only by the incident's owning thread or the operator, and sent alone",
                    ),
                    KeySpec::new(
                        "parent",
                        KeyType::Str,
                        "canonical issue URI or thread URI to adopt under: an issue parent also confers branch ancestry (future executions branch from / merge to its branch), a thread parent routes attention only and leaves the child on the base branch; null to orphan back to project-level routing and the base branch",
                    ),
                    KeySpec::new(
                        "old_string",
                        KeyType::Str,
                        "in-place edit: exact text in the description (or `field`) to replace; must match once unless replace_all. Not combinable with a whole value for the same field",
                    ),
                    KeySpec::new("new_string", KeyType::Str, "in-place edit: replacement for old_string"),
                    REPLACE_ALL,
                    KeySpec::new(
                        "field",
                        KeyType::Str,
                        "in-place edit target: description | title. Without it, the description when it contains old_string, else the title when only it does (the reply says so)",
                    ),
                    SUCCESS,
                    ISSUE_BUCKETS,
                ],
                authority: Authority::Anyone,
                label: "patch issue",
                example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER\",mode:\"patch\",payload:{status:\"closed\"}}]}) | close as a duplicate: write({changes:[{target:\"cairn://p/PROJECT/NUMBER\",mode:\"patch\",payload:{duplicate_of:\"cairn://p/PROJECT/OWNER_NUMBER\"}}]}) | in-place description edit: write({changes:[{target:\"cairn://p/PROJECT/NUMBER\",mode:\"patch\",payload:{old_string:\"- old bullet\",new_string:\"- new bullet\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Append,
                required: &[CONTENT],
                optional: &[],
                authority: Authority::Anyone,
                label: "append comment",
                example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER\",mode:\"append\",payload:{content:\"...\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                authority: Authority::Anyone,
                label: "delete issue",
                example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const PROJECT_THREADS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectThreads,
    uri_template: "cairn://p/{project}/threads",
    name: "Project threads",
    description: "First-class threads in this project, addressed by stable names",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[
            KeySpec::new(
                "name",
                KeyType::Str,
                "the thread's one identifier: a stable non-numeric name",
            ),
            KeySpec::new(
                "jurisdiction",
                KeyType::Str,
                "the thread's charter, which the operator reads whole before accepting",
            ),
        ],
        optional: &[
            CONTENT,
            KeySpec::new(
                "model",
                KeyType::Any,
                "the model the thread starts on: {backend, model} (e.g. {backend:\"agy\", model:\"gemini-4-neon\"}), or a bare name whose provider the name itself implies; default: the Thread agent's selection",
            ),
        ],
        authority: Authority::Anyone,
        label: "ask the operator for a thread (files a request; the thread does not exist yet, and the verdict will wake you)",
        example: "write({changes:[{target:\"cairn://p/PROJECT/threads\",mode:\"append\",payload:{name:\"topic\",jurisdiction:\"...\"}}]})",
    }],
};

pub(crate) const THREAD_DB_SCHEMA_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadDbSchema,
    uri_template: "cairn://p/{project}/t/{name}/db/schema",
    name: "Thread database schema",
    description: "Generated, read-only SQL source for this thread database. It includes tables, indexes, triggers, views, and other schema objects in deterministic order, with Cairn-owned and agent-owned objects identified explicitly. Schema mutations continue through SQL writes to the thread database; this projection is not a second mutation authority.",
    read_projections: NO_PROJECTIONS,
    related: &[RelatedSpec {
        label: "database overview and queries",
        kind: ResourceKind::ThreadDb,
        actions: true,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const THREAD_CHILDREN_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadChildren,
    uri_template: "cairn://p/{project}/t/{thread}/threads",
    name: "Child threads",
    description: "A top-level thread's child threads (tenet 1510), one level deep. Each is a thread in every respect (its own session, record, database, pages, services and wakes) addressed beneath its parent at cairn://p/{project}/t/{thread}/{child}, working inside the parent's charter and reporting to it: its headlines, questions and failed turns reach the parent, not the operator. Read it for each open child's charter, open questions, open issues and live headlines. Append to create one: only the parent thread itself may, from its session or a task it spawned; any other writer, including one acting for no thread, is refused, so the operator asks the parent. A child has no child threads, so a child's own address has no `threads` collection. Close a child by patching it with {status:\"closed\"}; closing the parent closes its children, and reopening the parent leaves them closed.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[
            KeySpec::new(
                "name",
                KeyType::Str,
                "the child's name, unique among this thread's children: a thread name that is not one of a thread's sub-addresses (chat, db, wakes, tasks, ...)",
            ),
            KeySpec::with_aliases(
                "jurisdiction",
                &["charter"],
                KeyType::Str,
                "the child's charter, which works inside this thread's own",
            ),
        ],
        optional: &[
            KeySpec::new("definition", KeyType::Str, "the agent definition the child's session runs; default: the Thread agent"),
            KeySpec::new(
                "model",
                KeyType::Any,
                "the model the child starts on: {backend, model}, or a bare name whose provider the name itself implies; default: the Thread agent's selection",
            ),
        ],
        authority: Authority::Anyone,
        label: "ask the operator for a child thread (files a request; the thread does not exist yet, and the verdict will wake you)",
        example: "write({changes:[{target:\"cairn:~/threads\",mode:\"append\",payload:{name:\"latency\",jurisdiction:\"Track and reduce p95 turn latency; report decisions to the parent\"}}]})",
    }],
};

pub(crate) const THREAD_QUEUE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadQueue,
    uri_template: "cairn://p/{project}/t/{thread}/queue",
    name: "Thread queue",
    description: "This thread's filtered slice of the runner's single queue: the same global positions, order and plain states. Read-only; change the canonical queue at cairn:@/queue with move, park or unpark.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const THREAD_DB_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadDb,
    uri_template: "cairn://p/{project}/t/{name}/db",
    name: "Thread database",
    description: "This thread's own durable SQL store: a private database that survives compaction, session teardown, and executor placement. SQL is the whole grammar — CREATE TABLE declares the schema. Read it bare for a compact schema overview (tables, columns with types, each table's max rowid as a size that costs a seek rather than a count, index counts), or with ?sql= (SELECT / read-only WITH / EXPLAIN / schema PRAGMA) — from any thread, by canonical URI. There is no per-task database: cairn:~/db from a spawned task resolves to this owning thread's store. Only the owning thread (and tasks it spawned) may write SQL or grant and revoke row writes on named agent-owned tables to an issue in the same project. Every node of that issue, including its tasks, may write those rows until revocation or issue resolution; reopening does not revive a grant. Granted writes are attributed to their node, and the bare overview lists live grants. The operator, through a page the thread owns or the app's database browser, may write rows. Every store is born with the thread's record, two tables whose shape is Cairn's and whose rows are the thread's: intent (one row at /db/intent/1) and journal (a kinded running record); the compaction seed renders both (cairn://skills/thread-db). The thread's own tables never enter the seed, which carries a one-line census of them instead. Thread-store rows are not exported.",
    read_projections: &[
        ProjectionSpec { key: "sql", values: "read-only SELECT/WITH, EXPLAIN [QUERY PLAN], or schema PRAGMA (literal and unencoded: do not URL-encode it; omit for the schema overview); cut after 60 s; a database fold interrupts it and it runs again once (the reply says so); the reply states its time" },
        ProjectionSpec { key: "table", values: "NAME — one table's full column list and every index on it (columns or expressions, unique/partial marks, a partial index's WHERE predicate), no elision (overview only)" },
        ProjectionSpec { key: "offset", values: "N rows (or tables) to skip (default 0)" },
        ProjectionSpec { key: "limit", values: "N rows (default 100, max 1000); N tables in the overview (default 40, max 200)" },
        ProjectionSpec { key: "format", values: "json: with sql=, JSONL rows; without it, the overview as one document (with table=, every column's type, nullability, key, and whether an insert must name it); omit for text" },
    ],
    related: &[
        RelatedSpec {
            label: "generated SQL schema",
            kind: ResourceKind::ThreadDbSchema,
            actions: false,
        },
        RelatedSpec {
            label: "one table's rows, each addressed by primary key",
            kind: ResourceKind::ThreadDbTable,
            actions: false,
        },
    ],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[KeySpec::new("sql", KeyType::Str, "one or more statements, ; separated (DDL + DML)")],
        optional: &[KeySpec::new("params", KeyType::Array(&KeyType::Any), "bound values: one flat array for a single statement, or one inner array per statement")],
        authority: Authority::Anyone,
        label: "execute SQL against this thread's store",
        example: r#"write({changes:[{target:"cairn:~/db",mode:"patch",payload:{sql:"CREATE TABLE notes(body TEXT); INSERT INTO notes(body) VALUES(?)",params:[[],["durable context"]]}}]})"#,
    }, MutationSpec {
        mode: ChangeMode::Patch,
        required: &[KeySpec::new("grant", KeyType::Object, "{tables: array of existing agent-owned table names (strings), to: unresolved child issue URI (make it a child of this thread first)}; owner only; local to this install; adds tables to existing live grants; do not combine with sql or revoke")],
        optional: &[],
        authority: Authority::Anyone,
        label: "grant an issue row writes on named tables",
        example: r#"write({changes:[{target:"cairn:~/db",mode:"patch",payload:{grant:{tables:["coord_children","coord_journal"],to:"cairn://p/rs/1080"}}}]})"#,
    }, MutationSpec {
        mode: ChangeMode::Patch,
        required: &[KeySpec::new("revoke", KeyType::Object, "{to: issue URI, tables?: array of table names (strings)}; owner only; omit tables to revoke the whole grant; do not combine with sql or grant")],
        optional: &[],
        authority: Authority::Anyone,
        label: "revoke an issue\'s row writes on some or all tables",
        example: r#"write({changes:[{target:"cairn:~/db",mode:"patch",payload:{revoke:{to:"cairn://p/rs/1080",tables:["coord_journal"]}}}]})"#,
    }],
};

pub(crate) const DB_TABLE_PROJECTIONS: &[ProjectionSpec] = &[
    ProjectionSpec {
        key: "where",
        values: "COL=VALUE, COL!=VALUE, COL=null (IS NULL) or COL!=null (IS NOT NULL) — repeatable (AND); COL!=VALUE also matches a null; LIKE and ranges stay in ?sql=",
    },
    ProjectionSpec {
        key: "order",
        values: "COL ascending or -COL descending (default: primary key ascending)",
    },
    ProjectionSpec {
        key: "offset",
        values: "N rows to skip (default 0)",
    },
    ProjectionSpec {
        key: "limit",
        values: "N rows (default 100, max 1000)",
    },
    ProjectionSpec {
        key: "format",
        values: "json for one document with rows as column-name objects; omit for a markdown table",
    },
];

pub(crate) const DB_ROW_PROJECTIONS: &[ProjectionSpec] = &[ProjectionSpec {
    key: "format",
    values: "json for the row as a column-name object; omit for a markdown table",
}];

pub(crate) const THREAD_DB_TABLE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadDbTable,
    uri_template: "cairn://p/{project}/t/{name}/db/{table}",
    name: "Thread database table",
    description: "The rows of one table in this thread's database, each addressed by its own row URI when the table has a single-column primary key. Read with where= filters, ordering, and paging. Append a column map to insert a row, and the reply carries the new row's URI (a generated key included); append {rows:[...]} to insert up to 1000 in one transaction, the reply naming each row in order; add upsert:true to update a row's given columns, leaving the rest, when its primary key already exists. Patch or delete the collection with where= in the target to change every matching row; the reply carries the count, and without where= the write is refused. On a child thread's headlines, its parent patches {seen:{through:N}} (no where=) to mark them read through headline N; that cursor is the parent's own, and the operator's reading never moves it. The affordance block lists the live columns, types, nullability, and primary key. The segment `schema` is reserved: read a table named `schema` with ?sql= or the database's ?table=schema.",
    read_projections: DB_TABLE_PROJECTIONS,
    related: &[RelatedSpec {
        label: "database overview and queries",
        kind: ResourceKind::ThreadDb,
        actions: true,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Append,
            required: &[],
            optional: &[],
            authority: Authority::Anyone,
            label: "insert one row (payload is a column map), or many with {rows:[...]}; upsert:true updates the given columns on a primary-key conflict",
            example: r#"write({changes:[{target:"cairn:~/db/TABLE",mode:"append",payload:{rows:[{COLUMN:"a"},{COLUMN:"b"}]}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[],
            authority: Authority::Anyone,
            label: "update columns of every row the target's where= matches (payload is a column map); the reply carries the count",
            example: r#"write({changes:[{target:"cairn:~/db/TABLE?where=COLUMN=value",mode:"patch",payload:{COLUMN:"new"}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Delete,
            required: &[],
            optional: &[],
            authority: Authority::Anyone,
            label: "delete every row the target's where= matches; the reply carries the count",
            example: r#"write({changes:[{target:"cairn:~/db/TABLE?where=COLUMN=null",mode:"delete"}]})"#,
        },
    ],
};

pub(crate) const THREAD_DB_ROW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ThreadDbRow,
    uri_template: "cairn://p/{project}/t/{name}/db/{table}/{pk}",
    name: "Thread database row",
    description: "One row of a thread database table, addressed by its single-column primary key. Patch a column map to update it, or replace text in place in one column with {old_string, new_string, field?, replace_all?} (field defaults to the table's only non-key TEXT column, or among several to the one whose text contains old_string; these are operation keys unless the table has a column named old_string); delete to remove it. On a headlines row, {retire:true} sets until to now. The primary key is the row's address and is not patchable. A table with a composite or absent primary key has no row URIs; read its rows with ?sql= or the collection's where= filter.",
    read_projections: DB_ROW_PROJECTIONS,
    related: &[RelatedSpec {
        label: "database overview and queries",
        kind: ResourceKind::ThreadDb,
        actions: true,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[],
            authority: Authority::Anyone,
            label: "update columns of this row (payload is a column map), or replace text in place in one column ({old_string, new_string, field?, replace_all?})",
            example: r#"column map: write({changes:[{target:"cairn:~/db/TABLE/PK",mode:"patch",payload:{COLUMN:"value"}}]}) | text replacement: write({changes:[{target:"cairn:~/db/intent/1",mode:"patch",payload:{old_string:"old",new_string:"new",field:"working"}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Delete,
            required: &[],
            optional: &[],
            authority: Authority::Anyone,
            label: "delete this row",
            example: r#"write({changes:[{target:"cairn:~/db/TABLE/PK",mode:"delete"}]})"#,
        },
    ],
};

pub(crate) const THREAD_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Thread,
    uri_template: "cairn://p/{project}/t/{name}",
    name: "Thread",
    description: "A first-class thread overview: its live children (unresolved, most recently active first, with live detail) and a count of resolved ones (merged, closed, done) with the address that lists them, then those same children's branches' literal head/base and bounded ahead/behind counts (≥ means capped; unresolved ancestry is unknown). Reading never prepares branches or acquires a checkout. Its session owns the same job-scoped resources an execution node does, addressed beneath the thread name: /chat, /queue (this thread's slice of the run queue; reorder at cairn:@/queue), /todos, /tasks, /task/{task}, /messages, /wakes, /questions, /permissions, /terminal/{slug}, /browser, /repl/{slug}, /calls, /agent-calls, /progress, /symbols, /db, /pages, /services, /checks (the check requests it filed; append one with {suite, revision}, the revision required). The session has no branch. Branch-shaped resources (diff, changed, rebase) do not apply to the thread session itself.",
    read_projections: &[ProjectionSpec {
        key: "children",
        values: "live (default: unresolved children, resolved ones counted on one line) | resolved (merged, closed or done children only, most recently resolved first) | all; the Child branches table follows the same selection",
    }],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[
                KeySpec::new(
                    "action",
                    KeyType::Str,
                    "stop; interrupts a live turn and parks the session warm, or cancels runless pending work and idles the session job",
                ),
                KeySpec::new("jurisdiction", KeyType::Str, ""),
                KeySpec::new(
                    "status",
                    KeyType::Str,
                    "active | closed; closing makes the thread dormant (out of thread listings, refuses prompts and wakes) while keeping its transcript, children, and address — patch it back to active to reopen",
                ),
                KeySpec::new("definition", KeyType::Str, "thread definition JSON"),
                KeySpec::new(
                    "name",
                    KeyType::Str,
                    "the thread's one identifier; renaming re-points every link to it",
                ),
                KeySpec::new(
                    "model",
                    KeyType::Any,
                    "model this thread's session runs on: {backend, model} or a bare name whose provider the name implies; crossing providers closes the current session and requires Continue to launch its successor",
                ),
                KeySpec::new(
                    "parent",
                    KeyType::Any,
                    "move the thread: a top-level thread's URI to make it that thread's child, or null to make it top-level; takes name beside it and nothing else. Its session, record and issues stay; its open questions and headline cursor go to its new reader; its old address keeps resolving. The operator moves any thread; a parent moves only its own child; a thread with child threads cannot become one",
                ),
                PLACEMENT_DEFAULT_EXECUTOR,
            ],
            authority: Authority::Anyone,
            label: "patch, move or stop thread",
            example: "write({changes:[{target:\"cairn://p/PROJECT/t/NAME\",mode:\"patch\",payload:{action:\"stop\"}}]}) | set the placement default: write({changes:[{target:\"cairn:~\",mode:\"patch\",payload:{executor:{os:\"linux\"}}}]})",
        },
        MutationSpec {
            authority: Authority::Anyone,
            label: "append thread message",
            example: "write({changes:[{target:\"cairn://p/PROJECT/t/NAME\",mode:\"append\",payload:{content:\"...\"}}]})",
            ..MESSAGE_APPEND
        },
        MutationSpec {
            mode: ChangeMode::Delete,
            required: &[],
            optional: &[],
            authority: Authority::Anyone,
            label: "delete thread",
            example: "write({changes:[{target:\"cairn://p/PROJECT/t/NAME\",mode:\"delete\"}]})",
        },
    ],
};

pub(crate) const CHANGED_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Changed,
    uri_template: "cairn://p/{project}/{number}/changed",
    name: "Issue changed files",
    description: "The issue’s net change: the file rows of its change node’s diff",
    read_projections: &[
        ProjectionSpec {
            key: "glob",
            values: "PATTERN",
        },
        ProjectionSpec {
            key: "output_mode",
            values: "files_with_matches|content|count",
        },
        ProjectionSpec {
            key: "limit",
            values: "files listed (default all)",
        },
    ],
    related: &[RelatedSpec {
        label: "node diff",
        kind: ResourceKind::NodeDiff,
        actions: false,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const ISSUE_EXECUTIONS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::IssueExecutions,
        uri_template: "cairn://p/{project}/{number}/executions",
        name: "Issue executions",
        description: "Executions for an issue. Every listed execution links to its snapshot at cairn://p/PROJECT/NUMBER/executions/SEQ. Withdraw held work there with standalone Patch {cancel:true}; only its authenticated filing node/thread, its actual parent thread, or the verified operator may cancel. Withdrawn history retains who acted and when, even after its gates are removed. Append {agent?, deliver?, addons?, review?, models?, skills?, branch?, continuity?, contribution?, cutFrom?, cutOnto?, lifecycle?, overrides?, after?} to start a new execution programmatically. On a merged, closed or done issue this files a successor issue with the original parent and the caller's settings, overrides and after gates, and starts the work there; the original is never reopened. Closed or done unmerged work continues from its latest branch head through continuity; merged work starts from base. An Adjusted line names the successor and starting source. An empty append starts with the defaults: a PR, planned first and independently reviewed. Send {addons:[], review:false} only for mechanical work whose method is already given by what prompted it (a version pin bump, a lint finding that names its fix, a mechanical rename), and {deliver:\"report\"} for a result that should not become a PR. The reply carries the settings in force and which were defaults, what the execution ends in, one line per agent step with what it would pick `now:` (each step selects at its own launch; a single-model allotment is `(exact)`), and the patch and re-append that change it. Every ordinary filing replaces older pending attempts atomically. A held successor leaves current canonical work running until release; an immediate successor, or the held successor's eventual release, supersedes canonical work (its nodes are fenced and its agents stopped). With `after` the execution is filed HELD and starts only when every gate clause is satisfied; a `tenet_verdict` clause holds it on the operator's verdict on a tenet. A thread of this project filing on an issue with no parent adopts it first, so the issue takes its place in that thread's slice of the run queue and its attention (plan gates, reviews, failures) reaches the thread; an existing parent of either kind, and a start by the operator or by an issue's own agent, are left as they are. A preview names the adoption it would make; a filing refused before launch adopts nothing, and one refused after keeps the adoption and says so.",
        read_projections: NO_PROJECTIONS,
        related: &[RelatedSpec {
            label: "execution snapshot (SEQ from this collection; cancel held work there)",
            kind: ResourceKind::IssueExecution,
            actions: true,
        }],
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Append,
            required: &[],
            optional: &[
                EXECUTION_AGENT,
                EXECUTION_DELIVER,
                EXECUTION_ADDONS,
                EXECUTION_REVIEW,
                EXECUTION_MODELS,
                EXECUTION_SKILLS,

                EXECUTION_BRANCH,
                EXECUTION_CONTINUITY,
                EXECUTION_CONTRIBUTION,
                EXECUTION_CUT_FROM,
                EXECUTION_CUT_ONTO,
                KeySpec::new(
                    "lifecycle",
                    KeyType::Str,
                    "canonical|parallel — defaults to canonical, this issue's next attempt. Every ordinary filing replaces older pending attempts. A held successor preserves current canonical work until release; an immediate successor or eventual release supersedes and fences that canonical execution. `parallel` declares an alternative that runs beside the canonical one, never claims to be the issue's implementation, and is never fenced by a successor",
                ),
                LAUNCH_OVERRIDES,
                AFTER_GATES,
            ],
            authority: Authority::Anyone,
            label: "start execution",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions\",mode:\"append\",payload:{addons:[],review:false}}]})",
        }],
    };

pub(crate) const ISSUE_EXECUTION_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::IssueExecution,
        uri_template: "cairn://p/{project}/{number}/executions/{exec_seq}",
        name: "Execution snapshot",
        description: "Standalone Patch {cancel:true} withdraws only live, held, unreleased work (parallel holds included), by its authenticated filing node/thread, its issue\'s actual parent thread, or the verified desktop operator. Preview validates without writes. Unknown legacy filing identity grants no filer authority. Withdrawal records actor/time, removes gates, and never starts or stops a node. Released work must instead be parked through its actual node URI with Patch {action:\"stop\"}. A single execution's frozen snapshot: its graph (nodes/edges/trigger), every agent snapshot (prompt, tools, model selection, fence, skills), and skills. Read renders it, with its settings, who filed it and every agent edit since. Patch {agent, snapshot} merges the given snapshot fields over one agent snapshot (send only what changes; a full snapshot replaces every field), mirroring the UI snapshot editor (fence reaches a live session immediately, model on the next turn, prompt on the next session). It is how a step's allotment is changed live: snapshot {models:[...]} is what a step that has not launched yet selects within, and every edit that changes something is recorded. An agent cannot edit its own snapshot, nor change the fence of any agent in its own execution. Read also lists every condition evaluation; Patch {reevaluate} re-runs a condition that blocked and routed nowhere, recording a new routed or blocked row beside the old one.",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Patch,
            required: &[
                KeySpec::new(
                    "agent",
                    KeyType::Str,
                    "agentConfigId key in the snapshot's agents map",
                ),
                KeySpec::new(
                    "snapshot",
                    KeyType::Object,
                    "agent-snapshot fields to merge over the current snapshot (camelCase; send only what changes, or a full AgentSnapshot to replace every field)",
                ),
            ],
            optional: &[],
            authority: Authority::Anyone,
            label: "edit agent snapshot",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions/2\",mode:\"patch\",payload:{agent:\"builder\",snapshot:{fence:\"deny\"}}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[KeySpec::new(
                "reevaluate",
                KeyType::Str,
                "id of a blocked condition node in this execution's recipe",
            )],
            optional: &[],
            authority: Authority::Anyone,
            label: "re-evaluate blocked condition",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions/2\",mode:\"patch\",payload:{reevaluate:\"check-risk\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[KeySpec::new(
                "cancel",
                KeyType::Bool,
                "standalone true withdraws live, held, unreleased work; filing node/thread, actual parent thread, or verified operator only. Removes gates and records actor/time; never stops running nodes",
            )],
            optional: &[],
            authority: Authority::Anyone,
            label: "withdraw held execution",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions/SEQ\",mode:\"patch\",payload:{cancel:true}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[KeySpec::new(
                "release",
                KeyType::Bool,
                "true starts a HELD execution now, without waiting for its after: gates (it joins the end of the run queue); recorded as an override with the acting principal",
            )],
            optional: &[],
            authority: Authority::Anyone,
            label: "release held execution early",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions/2\",mode:\"patch\",payload:{release:true}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[KeySpec::new(
                "after",
                KeyType::Array(&KeyType::Object),
                "full replacement list of a HELD execution's gate clauses, using the launch after vocabulary (see cairn://help?kind=issue-executions); a kept clause keeps its evidence, and [] starts it now. On a queued execution none of whose nodes has launched, a non-empty list holds it again on those gates: it leaves the run queue, keeps its execution number, and the acting principal is recorded (only its filing node/thread, its issue's actual parent thread, or the verified operator may do this). Refused once any node has launched",
            )],
            optional: &[],
            authority: Authority::Anyone,
            label: "set gates on a held or not-yet-started execution",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/executions/2\",mode:\"patch\",payload:{after:[{fact:\"issue_resolution\",issue:\"cairn://p/PROJECT/12\",resolution:\"merged\"}]}}]})",
        }],
    };

pub(crate) const ISSUE_MESSAGES_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::IssueMessages,
        uri_template: "cairn://p/{project}/{number}/messages",
        name: "Issue messages",
        description: "Messages between agents working on an issue. Appending records on the issue log and leaves the existing side-channel notices for active agents except the sender; it does not interrupt a single session. Optional cc receives direct delivery under urgency/escalate, independently of the issue notices.",
        read_projections: &[
            ProjectionSpec {
                key: "before",
                values: "message number or address (the page before it)",
            },
            ProjectionSpec {
                key: "after",
                values: "message number or address (the page after it)",
            },
            ProjectionSpec {
                key: "since",
                values: "epoch seconds, YYYY-MM-DD (a local day), or RFC 3339 (inclusive)",
            },
            ProjectionSpec {
                key: "until",
                values: "epoch seconds, YYYY-MM-DD (a local day), or RFC 3339 (inclusive)",
            },
            ProjectionSpec {
                key: "offset",
                values: "N messages skipped, oldest first; -N reads the last N (a page's footer names the next page); without offset, since, or after the page is the newest messages",
            },
            ProjectionSpec {
                key: "limit",
                values: "N (at most 200)",
            },
        ],
        related: ISSUE_MESSAGES_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            authority: Authority::Anyone,
            label: "append message",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/messages\",mode:\"append\",payload:{content:\"...\"}}]})",
            ..MESSAGE_APPEND
        }],
    };

pub(crate) const ISSUE_COMMENTS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::IssueComments,
        uri_template: "cairn://p/{project}/{number}/comments",
        name: "Issue comments",
        description: "Stored comments on an issue, each with its stable id, source (user or agent), and timestamp. A new comment is an append to the issue URI (cairn://p/PROJECT/NUMBER); an append of content here is carried out there, and the reply says so. Edit or delete an existing one through its cairn://p/PROJECT/NUMBER/comments/{id} member URI.",
        read_projections: NO_PROJECTIONS,
        related: ISSUE_COMMENTS_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const ISSUE_COMMENT_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::IssueComment,
        uri_template: "cairn://p/{project}/{number}/comments/{comment_seq}",
        name: "Issue comment",
        description: "A single issue comment addressed by its stable, 1-based per-issue sequence (the N in /comments/N, shown as [#N] in the issue's comment list); patch edits its content, delete removes it.",
        read_projections: NO_PROJECTIONS,
        related: ISSUE_COMMENT_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[CONTENT],
                optional: &[],
                authority: Authority::Anyone,
                label: "edit comment",
                example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/comments/N\",mode:\"patch\",payload:{content:\"...\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                authority: Authority::Anyone,
                label: "delete comment",
                example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/comments/N\",mode:\"delete\"}]})",
            },
        ],
    };

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_start_prose_names_exactly_the_declared_keys() {
        let nested = EXECUTION.nested.expect("execution declares its keys");
        let shape = object_shape(nested.keys);
        assert!(
            EXECUTION.note().starts_with(&format!("true | {shape} ")),
            "issue-create `execution` prose must open with {shape}: {}",
            EXECUTION.note()
        );
        let append = ISSUE_EXECUTIONS_CONTRACT
            .mutations
            .iter()
            .find(|spec| spec.mode == ChangeMode::Append)
            .expect("the executions collection takes an append");
        let shape = object_shape(append.required.iter().chain(append.optional));
        assert!(
            ISSUE_EXECUTIONS_CONTRACT
                .description
                .contains(&format!("Append {shape} to start")),
            "executions collection prose must name {shape}"
        );
    }

    #[test]
    fn thread_db_patch_keeps_sql_primary_and_grants_separate() {
        let mutations = THREAD_DB_CONTRACT.mutations;
        assert_eq!(mutations.len(), 3);
        for (spec, key) in mutations.iter().zip(["sql", "grant", "revoke"]) {
            assert_eq!(spec.mode, ChangeMode::Patch);
            assert_eq!(spec.required.len(), 1);
            assert_eq!(spec.required[0].key, key);
            for other in ["sql", "grant", "revoke"] {
                assert_eq!(spec.accepts_key(other), other == key);
            }
        }
        assert!(matches!(mutations[1].required[0].ty, KeyType::Object));
        assert!(matches!(mutations[2].required[0].ty, KeyType::Object));
    }
}
