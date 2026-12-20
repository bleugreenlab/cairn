//! The search resources: ranked full-text and read-only SQL over one corpus.
//!
//! The description is the feature's whole reference, since the affordance
//! block and `cairn://help` render it: the scopes, both views' columns, the
//! kind vocabulary, `hits()`, the lazy-column rules and every bound.

use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;
use serde::{Deserialize, Serialize};

/// The verified text projection a lexical search matches instead of the transcript.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthoredSearch {
    Operator,
}

/// The `kind` filter's help: the public kinds of `SearchContentType` in its
/// order. `cairn-common` cannot see that enumeration, so cairn-core's
/// `the_kind_help_lists_every_public_kind` holds this text to it.
pub const SEARCH_KIND_VALUES: &str =
    "comma list of issue, comment, artifact, chat_turn, message, post, tenet, thread_row, help, file, skill, agent, recipe, workflow, response, route";

macro_rules! search_description {
    ($scope:literal) => {
        concat!(
            $scope,
            " When a project or workspace search finds little here, it may send the query to the configured web provider and list web results after the local ones, marked external; add &local to keep a search local, or read cairn://search/web?q= to search the web on purpose.",
            " The corpus is issues (with their labels), comments, artifacts (every version, one hit \
             per artifact), messages (directs, issue, thread and board messages, each at its own \
             cairn://p/KEY/messages/N and found from its sender's and every recipient's scope), \
             chat turns (one document per indexed transcript event, packed history included), \
             posts, tenets (with their verdicts), thread-database rows and help pages (one per \
             resource kind at cairn://help?kind=SLUG, and the general cairn://help) and project files \
             (kind file, at file:PATH?branch=main, only your own run's project). File hits come from \
             the default branch: a file only on your branch is not found, and a hit whose path your \
             branch changed is marked; read file:PATH for your branch's text. Library definitions in \
             force (kinds skill, agent, recipe, workflow, response, route, at cairn://skills/ID and \
             the like) are the project's for a project search and the workspace's for one without \
             a project. docs/search.md lists \
             what it does not cover and where to look instead. It returns only what a plain read \
             would: an outside client's grant excludes thread_row (cairn/8011).\n\
             q= ranks lexically, two lines per hit (uri, kind, time, role, turn span, then an \
             excerpt), and adjacent turns of one conversation merge into one hit. Add &semantic to \
             request the meaning lane (live benchmark: about 1.3 s total at p90 when it fell back \
             because the turn index was unavailable). Each q= search is kept: its reply names \
             cairn://searches/N, which reads the same ranked addresses later, and its next page \
             continues that ranking rather than searching again.\n\
             authored=operator matches only verified operator words in chat, including attested \
             annotation comments. It stays local, requires lexical search and cannot be combined with \
             &semantic or in=title. role=user is a transcript role, not evidence of authorship. For historical \
             comments without authorship evidence, use ordinary kind=chat_turn for context. \
             If the search index upgrade is pending, ordinary search is still available.\n\
             sql= runs one read-only SELECT or WITH (EXPLAIN allowed) over three views and nothing \
             else (live application state is cairn://db?sql=):\n\
             documents(key, uri, kind, project, issue, node, turn, thread, role, title, body, \
             created_at): key is the unique `type:id` source key; uri opens the document, and \
             several events of one turn share it, as do an artifact's versions; kind is \
             issue|comment|artifact|chat_turn|message|post|tenet|thread_row|help|file|skill|agent|recipe|workflow|response|route; project and thread are today's names (NULL for a \
             workspace post or a document outside any thread); issue is the issue number; node is \
             `exec/node[/task/T]`; turn is the transcript turn; created_at is epoch seconds.\n\
             thread_rows(key, uri, thread, table_name, row_key, row, created_at): one per row of a \
             thread table with a single-column primary key.\n\
             hits('query'[, 'filters'])(key, rank, snippet): ranked index matches, a table to join \
             on key; filters take q='s grammar (kind=chat_turn&since=2026-11-01&thread=harness). \
             hits('query', 'authored=operator') matches and snippets verified operator text; \
             documents.body is still the ordinary indexed text. Chat events with only verified \
             authored text join to those hits but do not appear in ordinary documents scans. The table contributes \
             at most 1,000 ranked keys, and the reply says when more matched.\n\
             body, snippet and row are lazy: filled after the statement runs, so they may appear \
             only as bare select-list items, and a statement selecting one (or * over a view) must \
             end in LIMIT n with n at most 100. body is the indexed text (a JSON-string body is \
             unwrapped; the uri is the source of truth for verbatim content) and NULL when empty; \
             read tool results are not indexed, so they are neither hits nor rows. row is the row's \
             columns as a JSON object, read live.\n\
             Bounds: 5 s per statement; 50 rows a page by default, limit= up to 200. Both modes \
             page in records with offset= and limit=, and a cut reply continues at the first \
             unseen hit or row.\n\
             Example: SELECT d.issue, count(*) n FROM hits('cairn-ext', 'kind=chat_turn') h JOIN \
             documents d USING (key) GROUP BY d.issue ORDER BY n DESC"
        )
    };
}

macro_rules! search_projections {
    ($($extra:expr),* $(,)?) => {
        &[
            ProjectionSpec {
                key: "q",
                values: "QUERY: ranked lexical full-text (literal text; spaces need no encoding)",
            },
            ProjectionSpec {
                key: "sql",
                values: "one read-only SELECT/WITH over documents, thread_rows and hits() (literal and unencoded: do not URL-encode it); cut after 5 s",
            },
            ProjectionSpec {
                key: "kind",
                values: SEARCH_KIND_VALUES,
            },
            ProjectionSpec {
                key: "since",
                values: "epoch seconds, YYYY-MM-DD (a local day) or RFC 3339 (inclusive)",
            },
            ProjectionSpec {
                key: "until",
                values: "epoch seconds, YYYY-MM-DD (a local day) or RFC 3339 (inclusive)",
            },
            ProjectionSpec {
                key: "issue",
                values: "NUMBER or issue URI: one issue's history",
            },
            ProjectionSpec {
                key: "thread",
                values: "NAME or thread URI: a thread's chat, database rows and its issues' documents",
            },
            ProjectionSpec {
                key: "role",
                values: "assistant|user|tool (chat turns) | user|agent (comments) | agent|operator|system (messages; system is machine notices such as main cadence and started-working lines)",
            },
            ProjectionSpec {
                key: "in",
                values: "title (match titles only)",
            },
            ProjectionSpec {
                key: "authored",
                values: "operator (verified operator words in chat; lexical only, not with semantic or in=title; pass inside hits() for SQL)",
            },
            ProjectionSpec {
                key: "offset",
                values: "records to skip: q=: hits (at most 900); sql=: rows; the reply names the next page",
            },
            ProjectionSpec {
                key: "limit",
                values: "q=: hits per page (default 20, max 100); sql=: rows per page (default 50, max 200)",
            },
            ProjectionSpec {
                key: "semantic",
                values: "flag (bare or =true|false|1|0) with q=: also match by meaning; falls back to text if the meaning lane is unavailable",
            },
            ProjectionSpec {
                key: "local",
                values: "bare flag with q=: keep this search local",
            },
            $($extra,)*
        ]
    };
}

pub(crate) const PROJECT_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectSearch,
    uri_template: "cairn://p/{project}/search",
    name: "Project search",
    description: search_description!(
        "Search one project's corpus (and workspace posts). cairn:@/search is your project's; \
         cairn:~/search narrows to your thread or issue, and cairn://search widens to the \
         workspace."
    ),
    read_projections: search_projections!(),
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const WORKSPACE_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::WorkspaceSearch,
    uri_template: "cairn://search",
    name: "Workspace search",
    description: search_description!(
        "Search every project's corpus; project=KEY narrows to one. Reads are workspace-open, \
         so search across projects shows what reading them would."
    ),
    read_projections: search_projections!(ProjectionSpec {
        key: "project",
        values: "KEY: one project's corpus",
    }),
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const JOB_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::JobSearch,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/search",
    name: "Home search",
    description: search_description!(
        "Search your home (cairn:~/search): from a thread, everything under the thread (its own \
         chat, its database rows, and its child issues' and sub-issues' documents and chats); \
         from an issue node or task, that issue's history."
    ),
    read_projections: search_projections!(),
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const WEB_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::SearchWeb,
    uri_template: "cairn://search/web",
    name: "Web search",
    description: "Search the configured web provider and return external URLs to read. The query is sent to that provider. Automatic search cannot recognize private names that look like ordinary words.",
    read_projections: &[
        ProjectionSpec { key: "q", values: "literal search query" },
        ProjectionSpec { key: "limit", values: "positive number of hits (default 10)" },
        ProjectionSpec { key: "offset", values: "number of hits to skip" },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

const STORED_SEARCH_PROJECTIONS: &[ProjectionSpec] = &[
    ProjectionSpec {
        key: "offset",
        values: "kept results to skip; the reply names the next page",
    },
    ProjectionSpec {
        key: "limit",
        values: "kept results per page (default 20, max 100)",
    },
];

pub(crate) const STORED_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::StoredSearch,
    uri_template: "cairn://searches/{id}",
    name: "Kept search",
    description: "One search as it ran: its query, scope, mode, time and searcher, then its \
         ranked result addresses in their kept order (the top 100). The ranking is as it was then; \
         each address's title and date are read now, so a result whose document is gone keeps \
         its rank and says so. No result text is kept: open an address to read it. Reading the \
         search's scope again with the same q= is a new search with a new address. A web search \
         (cairn://search/web) is kept the same way, as its URLs alone, with no provider text. Kept 30 \
         days.",
    read_projections: STORED_SEARCH_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

const SEARCHES_PROJECTIONS: &[ProjectionSpec] = &[
    ProjectionSpec {
        key: "project",
        values: "KEY: searches in one project's scopes",
    },
    ProjectionSpec {
        key: "node",
        values: "node, task or thread URI: the searches its run made",
    },
    ProjectionSpec {
        key: "contains",
        values: "TEXT: searches whose query contains it (a substring, not a search)",
    },
    ProjectionSpec {
        key: "offset",
        values: "searches to skip; the reply names the next page",
    },
    ProjectionSpec {
        key: "limit",
        values: "searches per page (default 50, max 200)",
    },
];

pub(crate) const SEARCHES_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Searches,
    uri_template: "cairn://searches",
    name: "Kept searches",
    description: "Every kept search, newest first: its address, query, scope, mode, searcher, \
         time and how many results were kept. Each line opens at cairn://searches/N.",
    read_projections: SEARCHES_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

const NODE_SEARCHES_PROJECTIONS: &[ProjectionSpec] = &[
    ProjectionSpec {
        key: "offset",
        values: "searches to skip; the reply names the next page",
    },
    ProjectionSpec {
        key: "limit",
        values: "searches per page (default 50, max 200)",
    },
];

pub(crate) const NODE_SEARCHES_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeSearches,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/searches",
    name: "Home searches",
    description: "The searches this home's run made (cairn:~/searches, on a thread too: \
         cairn://p/{project}/{thread}/searches), newest first, each at \
         its kept address cairn://searches/N: a list to come back to after a rebuilt session or to \
         hand to a sub-agent.",
    read_projections: NODE_SEARCHES_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
