use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const DB_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Db,
        uri_template: "cairn://db",
        name: "Live database SQL projection",
        description: "Read-only access to the running app's existing local database connection. Read it bare for a compact schema overview (tables, a sentence saying what each one's rows are, the unit of each time column whose name does not say, columns with types, each table's max rowid as a size that costs a seek rather than a count, index counts), or use ?sql= with offset/limit row windows. A ?sql= read is cut after 60 s (product reads keep a 10-minute bound), because a long read holds a snapshot of the live database open, keeping every later row version in memory and blocking the log fold; a cut read is refused naming its elapsed time and statement. Large unindexed full scans are refused before execution unless opted in; use an indexed predicate or a narrowly bounded streaming SELECT. EXPLAIN and EXPLAIN QUERY PLAN are permitted for inspecting query plans. Write SQL verbatim: the sql value is taken literally, so a `%` (a LIKE wildcard) and spaces need no URL-encoding.",
        read_projections: &[
            ProjectionSpec { key: "sql", values: "read-only SELECT/WITH, EXPLAIN [QUERY PLAN], or schema PRAGMA (literal and unencoded: do not URL-encode it; a % LIKE wildcard rides as typed); cut after 60 s; a database fold interrupts it and it runs again once (the reply says so); the reply states its time" },
            ProjectionSpec { key: "allow_scan", values: "true to allow an intentional full scan with sql=; the normal SQL timeout still applies" },
            ProjectionSpec { key: "table", values: "NAME — what one table's rows are, its time units, foreign keys both ways, full column list and every index on it (columns or expressions, unique/partial marks, a partial index's WHERE predicate), no elision (overview only); find a table by what it holds with search({items:[{query:\"...\", kind:\"db_table\"}]})" },
            ProjectionSpec { key: "offset", values: "N rows to skip (default 0)" },
            ProjectionSpec { key: "limit", values: "N rows (default 100, max 1000)" },
            ProjectionSpec { key: "format", values: "json: with sql=, JSONL rows; without it, the overview as one document (with table=, every column's type, nullability, and key); omit for text" },
        ],
        related: &[RelatedSpec {
            label: "one table's rows, each addressed by primary key",
            kind: ResourceKind::DbTable,
            actions: false,
        }],
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const DB_TABLE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::DbTable,
    uri_template: "cairn://db/{table}",
    name: "Live database table",
    description: "The rows of one table in the running app's database, with the same read grammar as a thread database table. Structurally read-only: every mutation mode is refused. The affordance block lists the live columns, types, nullability, and primary key. The segment `schema` is reserved.",
    read_projections: super::issues::DB_TABLE_PROJECTIONS,
    related: &[RelatedSpec {
        label: "database overview and SQL",
        kind: ResourceKind::Db,
        actions: false,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const DB_ROW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::DbRow,
    uri_template: "cairn://db/{table}/{pk}",
    name: "Live database row",
    description: "One row of an application database table, by single-column primary key. Structurally read-only: every mutation mode is refused.",
    read_projections: super::issues::DB_ROW_PROJECTIONS,
    related: &[RelatedSpec {
        label: "database overview and SQL",
        kind: ResourceKind::Db,
        actions: false,
    }],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const CHANNELS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Channels,
    uri_template: "cairn://channels",
    name: "Channels",
    description: "iMessage and Telegram configuration and live health, with links to conversations and operator transports. Unaddressed text follows a native reply or goes to the last sender, with the default project used only when no send exists.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[CHANNEL_DEFAULT_PROJECT],
        optional: &[],
        authority: Authority::OperatorOnly,
        label: "set the default project whose oldest open thread takes unaddressed phone text",
        example: "write({changes:[{target:\"cairn://channels\",mode:\"patch\",payload:{defaultProject:\"cairn\"}}]})",
    }],
};

pub(crate) const CHANNELS_PROVIDER_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ChannelsProvider,
    uri_template: "cairn://channels/{provider}",
    name: "Channel conversations",
    description: "The conversations on one provider that the reader can reach, newest activity first. A thread reaches its own channel, its project's ambient channel, and any conversation bound to it with agent text; an issue node reaches its issue's channel and the project's ambient channel; the verified desktop operator reaches every active binding. A request that speaks for no run and carries no operator credential reaches none. Each row is the conversation's resource URI, its label (`operator chat · Telegram`), its provider address, the binding kind, the classes the reader may send (`agent_text` only while a send would be admitted), its last activity, and a copy-paste send.",
    read_projections: &[
        ProjectionSpec { key: "limit", values: "N rows (default 100, max 1000)" },
        ProjectionSpec { key: "project", values: "project key; only conversations whose binding targets it (the operator's view narrowed to one project)" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const CHANNELS_CONVERSATION_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ChannelsConversation,
    uri_template: "cairn://channels/{provider}/{conversation}",
    name: "Channel conversation",
    description: "One conversation the reader can reach: a header (label, provider address, binding, target, provider health, the send affordance) and then its messages oldest first, inbound and outbound interleaved, each with its Cairn id. An inbound message shows its sender, text, the address it opened with, and what the router did: delivered to a target, logged for routes (with each route firing, its outcome, and the acknowledgement it sent), or rejected with a reason. An outbound message shows its sender (a thread, a route, or Cairn), kind, text, and delivery state: pending, sent, failed with its attempt count and next retry, resolved, or expired. A Telegram conversation is cairn://channels/telegram/CHAT_ID and iMessage's cairn://channels/imessage/HANDLE. Append {content, replyTo?} to send plain text under the sender's attribution; replyTo is a Cairn message id this view shows and sends a native reply where the provider has one (an outbound line then reads `reply to ID`, and `sent plainly` when the provider has none). A reply to the sent message routes back to the sending thread, or to the sending node's issue.",
    read_projections: &[
        ProjectionSpec { key: "since", values: "epoch seconds; messages at or after" },
        ProjectionSpec { key: "limit", values: "N newest messages (default 50, max 500)" },
        ProjectionSpec { key: "direction", values: "in | out | all (default all)" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[CHANNEL_MESSAGE_CONTENT],
        optional: &[CHANNEL_MESSAGE_REPLY_TO],
        authority: Authority::Anyone,
        label: "send a message to this conversation",
        example: "write({changes:[{target:\"cairn://channels/telegram/CHAT_ID\",mode:\"append\",payload:{content:\"...\"}}]})",
    }],
};

pub(crate) const DEV_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Dev,
        uri_template: "cairn://dev",
        name: "Dev instance introspection",
        description: "Process-introspection tools for a running `bun run dev:instance` (the per-branch dev build you launched). read cairn://dev lists running instances and the available sub-tools: cairn://dev/db (read-only SQL against the instance's database) and cairn://dev/pid (the instance's OS process id, e.g. to target it with Axon accessibility).",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const DEV_DB_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::DevDb,
        uri_template: "cairn://dev/db",
        name: "Dev instance database SQL projection",
        description: "Read-only SQL against a running `bun run dev:instance` database (the per-branch dev build you launched), not the host app's own DB. The instance holds a process lock on its database file, so this queries the instance's own MCP callback server, which means the instance must be running. Same statement policy as cairn://db (SELECT, read-only WITH, EXPLAIN [QUERY PLAN], schema PRAGMAs) with offset/limit row windows. read cairn://dev/db with no ?sql lists registered instances and their running state; ?at=<branch-or-key> selects one (optional when exactly one is registered, or exactly one is running).",
        read_projections: &[
            ProjectionSpec { key: "sql", values: "read-only SELECT/WITH, EXPLAIN [QUERY PLAN], or schema PRAGMA (literal and unencoded: do not URL-encode it; a % LIKE wildcard rides as typed); omit to list dev instances" },
            ProjectionSpec { key: "allow_scan", values: "true to allow an intentional full scan with sql=; the normal SQL timeout still applies" },
            ProjectionSpec { key: "at", values: "branch name or slug key of the dev instance to query" },
            ProjectionSpec { key: "offset", values: "N rows to skip (default 0)" },
            ProjectionSpec { key: "limit", values: "N rows (default 100, max 1000)" },
        ],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const DEV_PID_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::DevPid,
        uri_template: "cairn://dev/pid",
        name: "Dev instance process id",
        description: "The OS process id(s) of the desktop GUI attached to running `bun run dev:instance`(s). Each desktop registers its own std::process::id() with its runner over WebSocket (authoritative, no lsof), so a caller can target the window with external tools such as Axon accessibility without shelling out. A windowless runner is reported as unavailable, never as the GUI pid. read cairn://dev/pid lists every running instance; ?at=<branch-or-key> selects one.",
        read_projections: &[
            ProjectionSpec { key: "at", values: "branch name or slug key of the dev instance to target" },
        ],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const DEV_LAUNCH_TICKET_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::DevLaunchTicket,
        uri_template: "cairn://dev/launch-ticket",
        name: "Dev instance launch ticket",
        description: "Issues the calling run a one-time ticket that admits one connection to the runner's dev-instance launch route within a minute. `bun dev:instance` asks for one itself: an agent shell has no credential it could otherwise present to that route, because the route is a WebSocket on the runner and an agent shell reaches the runner only through its executor's request relay.",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Append,
            required: &[],
            optional: &[],
            authority: Authority::Anyone,
            label: "issue a one-time launch ticket (a run only)",
            example: "write({changes:[{target:\"cairn://dev/launch-ticket\",mode:\"append\",payload:{}}]})",
        }],
    };

pub(crate) const LOGS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Logs,
        uri_template: "cairn://logs",
        name: "Cairn logs",
        description: "Read-only projection of Cairn's daily JSONL logs (the files under ~/.cairn/logs, also behind Settings \u{2192} Logs), every entry rendered as one plain line and scrubbed of registered credentials. Without a window it shows the newest file's last entries; with since=/until= it seeks to that span anywhere in a day (or across up to 7 days) and streams it, and grep streams the window too, so a 1 GB orchestrator day is searchable: e.g. ?process=orch&date=2026-12-11&since=19:55&until=22:30&grep=retention pass. Several processes merge by timestamp into one stream, each line prefixed [process]: ?process=orch,exec&since=2026-12-11T19:55:00Z&until=2026-12-11T20:05:00Z&grep=<request id>&exclude=placement rejection. A read scans a fixed budget; when it stops early it names the span it covered and gives a continue: read. process=orch|exec is the install owner's cross-project record, served only to a run acting for the install owner.",
        read_projections: &[
            ProjectionSpec { key: "process", values: "app (default) | mcp | server | orch (the orchestrator) | exec (the executor), a comma list (orch,exec), or all; several are merged by timestamp and each line is prefixed [process]; any of orch/exec makes the read the install owner's" },
            ProjectionSpec { key: "date", values: "YYYY-MM-DD, a UTC day (files rotate at UTC midnight); default is the newest file for the process" },
            ProjectionSpec { key: "since", values: "window start: RFC 3339 instant, or HH:MM[:SS] UTC on date=" },
            ProjectionSpec { key: "until", values: "window end (inclusive): RFC 3339 instant, or HH:MM[:SS] UTC on date=" },
            ProjectionSpec { key: "offset", values: "N lines to skip (negative tails the most recent N)" },
            ProjectionSpec { key: "limit", values: "N lines to return" },
        ],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

const GRANT_REVOKE: KeySpec = KeySpec::new(
    "revoke",
    KeyType::Bool,
    "must be true; takes effect on the next authorization check",
);

pub(crate) const GRANTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Grants,
    uri_template: "cairn://grants",
    name: "Authority grants",
    description: "Every journaled authority grant in this workspace: the normalized scope it covers (place plus action, e.g. workspace/default/tool/mcp/linear:write), its constraints, who it was issued to, its lifetime and status, and where it came from. A grant is what an operator's approval of a named authority boundary produces — installing or reconfiguring a workspace MCP server, or writing a capability-bearing workspace settings section. Ordinary project work needs no grant and appears nowhere here. Read cairn://grants/<id> for one grant and every decision that cited it; ?view=decisions lists the recent authorization journal instead of the grants, and ?view=leases lists the credential leases currently out — what a grant authorized, actually in someone's hands, with the destination it is bound to and when it expires. This is authorization, not containment: the logical namespace fence still owns host-path and sandbox crossings, and no grant here relaxes one.",
    read_projections: &[ProjectionSpec {
        key: "view",
        values: "grants (default) | decisions — the authorization journal | leases — live credential leases | reach — the standing grants your project holds, with the label to cite in run's grants | uses — runs made under them (label= narrows to one)",
    }],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const GRANT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Grant,
    uri_template: "cairn://grants/{id}",
    name: "Authority grant",
    description: "One journaled authority grant: its normalized scope, typed constraints, principal, audience, lifetime and status, provenance, and every authorization decision that cited it. Patch with revoke:true to revoke a grant you hold: a once, turn or session grant minted for your own run, a standing grant bound to you, or an execution-queue grant bound to the thread your run acts for (a thread holds its queue grants whatever their lifetime). Anyone else's grant, and every standing grant with no principal (those are workspace-wide), is the operator's to revoke at Settings → Grants in the Cairn desktop app, and a patch here is refused naming whose grant it is. Revocation records the revoker the runner resolved, never a name the caller gives, and takes effect on the very next authorization check, so a standing grant stops authorizing immediately rather than at the end of some window. A grant is never deleted — the journal that cites it has to stay readable.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[GRANT_REVOKE],
        optional: &[],
        authority: Authority::Anyone,
        label: "revoke a grant you hold (the operator revokes any grant at Settings → Grants)",
        example: r#"write({changes:[{target:"cairn://grants/GRANT_ID",mode:"patch",payload:{revoke:true}}]})"#,
    }],
};

pub(crate) const EXECUTORS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Executors,
        uri_template: "cairn://executors",
        name: "Fleet",
        description: "Every machine enrolled with this runner, listed by the public name that addresses it. One row per executor: name, platform, toolchains, link state, and how loaded it is right now. Ordinary runs omit `executor` and let Cairn place them, or state a platform with run({executor:{os:\"linux\"}}); these names are what a placement request accepts when a machine must be named — host-specific debugging, a machine-service MCP host, or a check's `executor:` block. Read cairn://executors/<name> for one machine in full. This serves the runner's cached fleet state and never provokes a fresh probe. write cairn://executors enrolls a machine over SSH: host and sshUser are the only required keys and everything else is derived. A new machine waits for the operator's approval before Cairn connects to it. The write then returns an enrollment operation id immediately instead of blocking on the SSH bootstrap; the operation's real phases are listed here and on the machine's own URI until it reports Ready.",
        read_projections: &[
            ProjectionSpec { key: "format", values: "json (every listed machine as the same typed entry cairn://executors/<name>?format=json carries, with the listing's counts; no prose sections)" },
        ],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[EXECUTOR_HOST, EXECUTOR_SSH_USER],
                optional: &[
                    EXECUTOR_PROJECT_KEYS,
                    EXECUTOR_BINARY_PATH,
                    EXECUTOR_CAIRN_HOME,
                    EXECUTOR_ID,
                    EXECUTOR_DEVICE_ID,
                    EXECUTOR_DISPLAY_NAME,
                    EXECUTOR_EXTRA_SSH_ARGS,
                    EXECUTOR_ROLE,
                    EXECUTOR_PUBLISH_KINDS,
                ],
                authority: Authority::OperatorApproval {
                    when: "; a machine that isn't enrolled yet",
                    after: "",
                },
                label: "enroll a machine, or repair an enrolled one by naming it unchanged",
                example: r#"write({changes:[{target:"cairn://executors",mode:"create",payload:{host:"bglab-ub.local",sshUser:"mitch"}}]})"#,
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    KeySpec::new("hostMemoryGroups", KeyType::Object, "supply alone: replaces persisted groups {key:{memberExecutorIds:[stable enrolled executor IDs],thisRunnerIsAdmissionAuthority:true}}; key matches ^[a-z][a-z0-9-]{0,62}$, at least two distinct members, no overlap; confirm common host-level memory source and sole runner admission authority first; {} clears groups; changes reset warm-up; enrollment removal requires explicit group reconfiguration"),
                    KeySpec::new("regenerateExecutorListenerCertificate", KeyType::Bool, "stage a new certificate and wait for every enrolled machine"),
                    KeySpec::new("forceListenerRotationCutover", KeyType::Bool, "promote despite unacknowledged machines"),
                    KeySpec::new("confirm", KeyType::Bool, "required for force cutover when machines would be stranded"),
                    KeySpec::new("forgetLearnedRequirement", KeyType::Object, "supply alone: {project: key or id, repository?: URL} forgets what a failed fetch taught about the project, for one repository or all of them; a dependency that really is private is learned again when a fetch of it next fails"),
                ],
                authority: Authority::Anyone,
                label: "configure host-memory groups, forget a learned project requirement, or rotate the executor listener certificate",
                example: r#"regenerate: write({changes:[{target:"cairn://executors",mode:"patch",payload:{regenerateExecutorListenerCertificate:true}}]}); force after naming casualties: write({changes:[{target:"cairn://executors",mode:"patch",payload:{forceListenerRotationCutover:true,confirm:true}}]})"#,
            },
        ],
    };

pub(crate) const EXECUTOR_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Executor,
        uri_template: "cairn://executors/{name}",
        name: "Executor",
        description: "Compact operational status for one enrolled machine: identity and platform, link/build/protocol state, placement telemetry, admission and queue state, occupancy, and every drain record with its owner. write patches its configuration (public name, runtime policy, drain, role, machine services, storage roots); delete removes it and revokes its enrollment, refused while work remains unless confirm:true. Design: docs/executor.md.",
        read_projections: &[
            ProjectionSpec { key: "view", values: "placements (compact decision list) | placement (one full decision; requires request) | attach-log (full latest attach-session diagnostic) | storage (volumes, owned bytes by category, storage guard, verdict, pressure and reclamation only) | inference-containment (Markdown; reads the latest paired Linux containment observation)" },
            ProjectionSpec { key: "request", values: "request id from view=placements; valid with view=placement" },
            ProjectionSpec { key: "format", values: "json (typed projection of the page's facts, or with view=storage of its storage slice; addressed by name, never by executor or device id)" },
        ],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    EXECUTOR_NEW_NAME,
                    EXECUTOR_RUNTIME_POLICY,
                    EXECUTOR_DRAINING,
                    EXECUTOR_DRAIN_REASON,
                    KeySpec::new("refs", KeyType::Array(&KeyType::Str), "issue URIs supporting draining:true"),
                    KeySpec::new("notice", KeyType::Any, "alone: {text, refs?, until?} sets your standing notice here; null clears it"),
                    EXECUTOR_ROLE,
                    EXECUTOR_MACHINE_SERVICES,
                    EXECUTOR_NODE_PROFILE,
                    EXECUTOR_REPAIRED,
                    EXECUTOR_REPROBE_GITHUB,
                    EXECUTOR_BUILD_ROOT,
                    EXECUTOR_WEIGHT_ROOTS,
                    EXECUTOR_OBJECT_MIRROR,
                    EXECUTOR_MEMORY_DIAGNOSTIC,
                    EXECUTOR_EXPECTED_GENERATION,
                ],
                label: "configure an enrolled machine",
                authority: Authority::OperatorApproval {
                    when: "; selecting a machine service on it, or nodeProfile,",
                    after: "",
                },
                example: r#"write({changes:[{target:"cairn://executors/bglab-ub",mode:"patch",payload:{draining:true}}]})"#,
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[EXECUTOR_REMOVAL_OPERATION_ID],
                optional: &[EXECUTOR_REMOVAL_CONFIRM],
                authority: Authority::Anyone,
                label: "remove a machine and revoke its enrollment",
                example: r#"write({changes:[{target:"cairn://executors/bglab-ub",mode:"delete",payload:{operationId:"unique-removal-id"}}]})"#,
            },
        ],
    };

const LEASE_REASON: KeySpec = KeySpec::new(
    "reason",
    KeyType::Str,
    "what the machine is needed for, shown on the operator's card and the lease",
);
const LEASE_TTL: KeySpec = KeySpec::new(
    "ttlMinutes",
    KeyType::Int,
    "minutes the lease stands without renewal; default 30, at most 240",
);
const LEASE_SCOPE: KeySpec = KeySpec::new(
    "scope",
    KeyType::Str,
    "whole | capacity; defaults to capacity when cores or memoryBytes is set, otherwise whole",
);
const LEASE_CORES: KeySpec = KeySpec::new(
    "cores",
    KeyType::Int,
    "positive logical cores reserved outside Cairn",
);
const LEASE_MEMORY: KeySpec = KeySpec::new(
    "memoryBytes",
    KeyType::Int,
    "positive host RAM bytes reserved outside Cairn",
);
const LEASE_ACTION: KeySpec = KeySpec::new("action", KeyType::Str, "renew | resize | release; resize replaces all capacity dimensions and preserves expiry unless ttlMinutes is supplied");
const LEASE_REVOKE_REASON: KeySpec = KeySpec::new(
    "reason",
    KeyType::Str,
    "why the operator ended it, told to the holder",
);
const LEASE_ID: KeySpec = KeySpec::new(
    "leaseId",
    KeyType::Str,
    "the lease you read; required for capacity changes and End Lease on a capacity lease",
);

pub(crate) const EXECUTOR_LEASE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ExecutorLease,
    uri_template: "cairn://executors/{name}/lease",
    name: "Machine lease",
    description: "One lease can stand per executor. A whole-machine lease (the default) quiesces other callers and inference, renews on holder activity, and ends with the holder job. A capacity lease reserves positive cores and/or memoryBytes outside Cairn, continues admitting work that fits, and expires at its explicit deadline regardless of batch activity. The read separates placement headroom from acknowledged executor enforcement. Capacity acquire, renew and growth require exact approval or a bounded standing service grant. An authenticated owner can shrink without extending expiry, or release. Capacity changes and operator End Lease require the expected leaseId. See docs/executor-enrollment.md, Machine leases.",
    read_projections: &[ProjectionSpec {
        key: "format",
        values: "json ({leased:false}, or the lease's id, state, holder, expiresAtMs and the count of work waiting on it)",
    }],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            mode: ChangeMode::Create,
            required: &[LEASE_REASON],
            optional: &[LEASE_TTL, LEASE_SCOPE, LEASE_CORES, LEASE_MEMORY],
            label: "lease this machine or reserve capacity",
            authority: Authority::OperatorApproval {
                when: ", which",
                after: " unless a standing grant covers your project or thread",
            },
            example: r#"write({changes:[{target:"cairn://executors/bginf-studio/lease",mode:"create",payload:{reason:"benchmark oMLX on an idle GPU",ttlMinutes:60}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[LEASE_ACTION],
            optional: &[LEASE_TTL, LEASE_ID, LEASE_CORES, LEASE_MEMORY],
            authority: Authority::Anyone,
            label: "renew, resize or release the lease you hold",
            example: r#"write({changes:[{target:"cairn://executors/bginf-studio/lease",mode:"patch",payload:{action:"renew",ttlMinutes:60}}]})"#,
        },
        MutationSpec {
            mode: ChangeMode::Delete,
            required: &[],
            optional: &[LEASE_REVOKE_REASON, LEASE_ID],
            authority: Authority::Anyone,
            label: "release the lease you hold (the operator ends any lease)",
            example: r#"write({changes:[{target:"cairn://executors/bginf-studio/lease",mode:"delete"}]})"#,
        },
    ],
};

pub(crate) const MCP_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Mcp,
        uri_template: "cairn://mcp/{server}/{tool-or-resource}",
        name: "External MCP gateway",
        description: "Configured external MCP servers reached through Cairn as a client. read cairn://mcp lists servers; read cairn://mcp/<server> shows the calling run's connection to it (connected, not connected, or closed, plus how its last server process ended and that process's last stderr lines), tool inputSchemas, resources, and resource templates, each with the address that reads it; read cairn://mcp/<server>/<resource-uri> proxies resources/read, so fill in a template's {...} and read it directly. The resource URI keeps its own query, and may leave out its scheme when that is the server's name: cairn://mcp/linear/issues?team=ENG sends linear://issues?team=ENG. grep, offset and limit scope the returned body; to send the server a parameter with one of those names, escape its first letter (%6Cimit=10). Invoke a tool with run {target:\"cairn://mcp/<server>/<tool>\", payload:{args_json:{...}}} (every tools/call goes through run, never write). A machine-service server (such as axon, desktop automation) runs on many machines, each with its own catalog: read cairn://mcp/<server> renders one section per machine and its state, never merged, and run's call-level executor:{name} or {os} chooses which machine serves the batch's calls (required when several serve it; the node default never chooses it). write cairn://mcp manages the server registry: create a new server, patch or delete one by name. A patch with action:restart instead drops the calling run's pooled connection to that server so its next call reconnects; a call already finds and replaces a closed connection on its own, so restart is for a server that is alive but wedged. A workspace-scope write (create, edit or remove; not a restart) edits ~/.cairn/settings.yaml and changes what every future agent in the workspace can run, so unless a grant already covers that server it raises an operator card and suspends your turn until the operator answers; a project-scope write edits the run's .cairn/config.yaml in place and asks no one.",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[MCP_NAME],
                optional: &[
                    MCP_TYPE,
                    MCP_COMMAND,
                    MCP_ARGS,
                    MCP_ENV,
                    MCP_EXECUTOR,
                    MCP_URL,
                    MCP_HEADERS,
                    MCP_ENABLED,
                    MCP_OAUTH,
                    MCP_SCOPE,
                ],
                label: "add MCP server",
                authority: Authority::OperatorApproval {
                    when: "; at workspace scope (the default) this",
                    after: "",
                },
                example: "write({changes:[{target:\"cairn://mcp\",mode:\"create\",payload:{name:\"playwright\",command:\"npx\",args:[\"@playwright/mcp@latest\"]}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    MCP_TYPE,
                    MCP_COMMAND,
                    MCP_ARGS,
                    MCP_ENV,
                    MCP_EXECUTOR,
                    MCP_URL,
                    MCP_HEADERS,
                    MCP_ENABLED,
                    MCP_OAUTH,
                    MCP_SCOPE,
                ],
                label: "edit MCP server",
                authority: Authority::OperatorApproval {
                    when: "; at workspace scope (the default) this",
                    after: "",
                },
                example: "write({changes:[{target:\"cairn://mcp/playwright\",mode:\"patch\",payload:{enabled:false}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[MCP_ACTION],
                optional: &[],
                authority: Authority::Anyone,
                label: "restart this run's connection to an MCP server",
                example: "write({changes:[{target:\"cairn://mcp/playwright\",mode:\"patch\",payload:{action:\"restart\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[MCP_SCOPE],
                label: "remove MCP server",
                authority: Authority::OperatorApproval {
                    when: "; at workspace scope (the default) this",
                    after: "",
                },
                example: "write({changes:[{target:\"cairn://mcp/playwright\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const HELP_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Help,
        uri_template: "cairn://help",
        name: "Help",
        description: "Complete on-demand reference: URI grammar, the read catalog, and the full (resource, mode) mutation matrix",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };
