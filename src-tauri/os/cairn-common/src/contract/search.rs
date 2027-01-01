use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthoredSearch {
    Operator,
}

macro_rules! search_kinds {
    () => {
        "issue, comment, artifact, chat_turn, message, post, tenet, thread_row, thread, question, request, notice, help, file, skill, agent, addon, workflow, response, route, db_table"
    };
}

pub const SEARCH_KIND_VALUES: &str = concat!("comma list of ", search_kinds!());

macro_rules! sql_projections {
    ($($extra:expr),* $(,)?) => {
        &[
            ProjectionSpec {
                key: "sql",
                values: "one read-only SELECT/WITH over documents, thread_rows and hits() (literal and unencoded: do not URL-encode it); cut after 5 s; columns and an example: cairn://help?kind=workspace-search",
            },
            ProjectionSpec {
                key: "offset",
                values: "rows to skip; the reply names the next page",
            },
            ProjectionSpec {
                key: "limit",
                values: "rows per page (default 50, max 200)",
            },
            $($extra,)*
        ]
    };
}

pub(crate) const PROJECT_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::ProjectSearch,
    uri_template: "cairn://p/{project}/search",
    name: "Project search",
    description: "Read-only SQL over what search indexes for one project (and workspace posts); \
         cairn:@/search is your project's. The views, their columns, the bounds and an example \
         are at cairn://help?kind=workspace-search. To find something by words, use `search`, \
         whose default scope is your project.",
    read_projections: sql_projections!(),
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const WORKSPACE_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::WorkspaceSearch,
    uri_template: "cairn://search",
    name: "Workspace search",
    description: concat!(
        "SQL over the search views: count, group and join what search indexes (documents, \
         thread_rows and hits()). To find something by words, use `search`. Read the statement \
         at the scope it should cover: cairn:~/search?sql= (your thread or issue), \
         cairn:@/search?sql= (your project and workspace posts) or cairn://search?sql= (every \
         project; project=KEY narrows to one).\n\
         sql= runs one read-only SELECT or WITH (EXPLAIN allowed) over these three and nothing \
         else (live application state is cairn://db?sql=):\n\
         documents(key, uri, kind, project, issue, node, turn, thread, role, title, body, \
         created_at): one row per indexed document. key is the unique `type:id` source key; uri \
         opens the document, and several events of one turn share it, as do an artifact's \
         versions; kind is one of ",
        search_kinds!(),
        "; project and thread are today's names (NULL for a workspace post or a document outside \
         any thread); issue is the issue number; node is `exec/node[/task/T]`; turn is the \
         transcript turn; role is assistant, user or tool for chat turns, user or agent for \
         comments, and agent, operator or system for messages (system is machine notices); \
         created_at is epoch seconds. A file is the default branch's text, and only your own \
         run's project has files.\n\
         thread_rows(key, uri, thread, table_name, row_key, row, created_at): one per row of a \
         thread table with a single-column primary key.\n\
         hits('query'[, 'filters'])(key, rank, snippet): ranked index matches, a table to join \
         on key. Words in double quotes inside the query, hits('\"two words\"'), match only together \
         and in order. filters are kind, since, until, issue, thread, role, in=title, \
         authored=operator and order=oldest or order=newest, joined with & \
         (kind=chat_turn&since=2026-11-01&thread=harness). It contributes at most 1,000 keys, and \
         the reply says when more matched: the best ranked, or with order the oldest or newest \
         documents holding every word. Rows still need their own ORDER BY created_at.\n\
         authored=operator matches and snippets only verified operator words in chat, including \
         attested annotation comments, and does not combine with in=title. documents.body is \
         still the ordinary indexed text, and chat events with only verified authored text join \
         to those hits but do not appear in ordinary documents scans. role=user is a transcript \
         role, not evidence of authorship.\n\
         body, snippet and row are lazy: filled after the statement runs, so they may appear \
         only as bare select-list items, and a statement selecting one (or * over a view) must \
         end in LIMIT n with n at most 100. body is the indexed text (a JSON-string body is \
         unwrapped; the uri is the source of truth for verbatim content) and NULL when empty; \
         read tool results are not indexed, so they are neither hits nor rows. row is the row's \
         columns as a JSON object, read live.\n\
         Bounds: 5 s per statement; 50 rows a page by default, limit= up to 200, and a cut reply \
         continues at the first unseen row. It returns only what a plain read would: an outside \
         client's grant excludes thread_row and db_table.\n\
         Example: SELECT d.issue, count(*) n FROM hits('cairn-ext', 'kind=chat_turn') h JOIN \
         documents d USING (key) GROUP BY d.issue ORDER BY n DESC"
    ),
    read_projections: sql_projections!(ProjectionSpec {
        key: "project",
        values: "KEY: one project's documents",
    }),
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const JOB_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::JobSearch,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/search",
    name: "Home search",
    description: "Read-only SQL over what search indexes for your home (cairn:~/search): from a \
         thread, everything under the thread (its own chat, its database rows, and its child \
         issues' and sub-issues' documents and chats); from an issue node or task, that issue's \
         history. The views, their columns, the bounds and an example are at \
         cairn://help?kind=workspace-search. To find something by words, use `search` with \
         scope `here`.",
    read_projections: sql_projections!(),
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const WEB_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::SearchWeb,
    uri_template: "cairn://search/web",
    name: "Web search",
    description: "The web scope of `search`: search({items:[{query:\"...\", scope:\"web\"}]}) sends the query to the configured web provider and returns external URLs to read. A project or workspace search that finds little here may send its query there too, listing web results after the local ones, marked external; local:true keeps a search on this machine. Automatic search cannot recognize private names that look like ordinary words.",
    read_projections: &[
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
        values: "kept results per page (default: the search's own page, 30 matches, 50 files or 20 ranked hits; max 100)",
    },
    ProjectionSpec {
        key: "around",
        values: "N lines before and after each file match, from the commit searched (max 50)",
    },
];

pub(crate) const STORED_SEARCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::StoredSearch,
    uri_template: "cairn://searches/{id}",
    name: "Kept search",
    description: "One search as it ran: its query, scope, mode, time and searcher, then its \
         result addresses in their kept order: the top 100 of a ranked search, or a pattern, \
         ast or glob search's matches up to 10,000, saying so if it stopped there. A ranked result's title and date are read now, so one whose \
         document is gone keeps its rank and says so. File matches are grouped under their file \
         with their lines, as they were in the commit the header names; add ?branch=COMMIT to a \
         file's address to open it as it was. Running the same search again is a new search \
         with a new address. A web search is kept as its URLs alone, with no provider text. \
         Kept 30 days.",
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
         cairn://p/{project}/t/{thread}/searches), newest first, each at \
         its kept address cairn://searches/N: a list to come back to after a rebuilt session or to \
         hand to a sub-agent.",
    read_projections: NODE_SEARCHES_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
