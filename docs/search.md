# Search

Cairn's search answers one question: **where did we discuss this?** Everything
below follows from taking that question literally — the answer is a place you can
open, not a document that happens to contain a word.

Two lanes retrieve, and they answer different halves of that question. The text
index matches the words a conversation used. The semantic lane matches what a
conversation was about, so a question asked in different vocabulary than the
conversation used still finds it. Neither is a fallback for the other: they are
fused.

The subsystem has these homes:

| Layer | Home | Responsibility |
|---|---|---|
| Text index + query | `src-tauri/os/cairn-db/src/storage/search_index.rs` and `search_index/` | Tantivy schema (`schema.rs`), outbox drain (`outbox.rs`), rebuilds (`rebuild.rs`), query construction (`terms.rs`, `query.rs`), ranking (`rank.rs`) |
| Document metadata | `src-tauri/os/cairn-db/src/storage/search_index/documents.rs` | One `search_documents` row per indexed document, in `cairn.search.db`; `locator.rs` beside it works out each row's address |
| Semantic corpus + retrieval | `src-tauri/os/cairn-embeddings/src/turns.rs` | Per-turn vectors, the sweep that builds them, cosine ranking |
| Enrichment, spans, fusion | `src-tauri/os/cairn-search/src/search/mod.rs` | Resolve coordinates, merge hits into hotspots, fuse the lanes, build URIs |
| The `search` verb | `src-tauri/os/cairn-common/src/search_call.rs`, `src-tauri/os/cairn-mcp/src/handlers/search_verb.rs` | An item's fields and defaults, the batch, and which engine answers |
| Ranked search | `src-tauri/os/cairn-search/src/search/resource.rs` | Scopes, filters, the ranked rendering |
| Search SQL | `src-tauri/os/cairn-search/src/search/sql.rs` | Search SQL execution, views, `hits()`, and lazy hydration; the shared planner lives in `cairn-core-base/src/resource_support/search_sql.rs` |
| Grant | `src-tauri/os/cairn-search/src/search/grant.rs` | Which kinds a caller's reads may see |
| Coverage catalog | `src-tauri/os/cairn-core-base/src/search_catalog.rs` | Every table described in a sentence and classified as indexed, within another kind or never indexed, held to the schema, the triggers and this document |
| Backfills | `src-tauri/os/cairn-db/src/storage/search_index/backfill.rs` | Resumable re-queueing of rows indexed before a document's shape changed |

The app navigation overlay consumes `search_content` for conversation matches;
agents use the `search` verb below. App destinations
are a separate metadata lookup: a matching issue title or Settings page must not
compete with an incidental mention inside a transcript.

## Web scope

A `search` item with `scope:"web"` sends its query to the workspace's
configured web provider. It takes `query`, `limit` (default 10), and
`offset`. The engine asks for enough hits to cover the requested page, up to
the provider's declared maximum, and slices the reply. A provider with no
result-count role returns its configured results as one page. The explicit
provider deadline is 15 seconds.

A project or workspace ranked search is thin when its lexical lane finds no
places, a query word is absent from the index, or no candidate place holds all
of two or more distinctive words. Thinness does not depend on the displayed
page or the semantic results. Eligible thin searches ask the same provider for
five results, with a three-second deadline. The local result remains intact
and web hits follow it, numbered separately. They are attributed to the
provider as untrusted external claims and never enter local ranking, indexing
or the search outbox.

Only an authenticated agent run can trigger this request. The workspace and
the caller's project must both permit it, and the provider must be selected
and keyed. A thread or issue scope, a local-only filter, or `local:true` keeps
the query on the machine. Before sending, the orchestrator checks its current
secret registry and rejects queries with unsafe shapes such as paths,
addresses, identifiers and hashes. This is a filter, not a guarantee: private terms that look like
ordinary language, such as customer names or unreleased feature names, can
still leave. Use `local:true` for queries that must not leave the machine.

The engine records the search outcome in `search_reads` and each provider
attempt in `outbound_calls`, including the acting run, provider, credential
reference and whether the request was automatic. These records contain no
query text or credential value. The outbound audit is install-local and
retained for 90 days.

## What search covers

Search is meant to be the first place to look for anything Cairn holds, so
what it does not cover is a decision, recorded here and in the catalog
registry (`search/catalog.rs`). The registry classifies every table of the
application database, and its tests fail when a table is added without a
classification, when a table gains `search_*` triggers without being marked
indexed, or when a class below loses its row in this document. The
classification is about a table's rows. The same entry describes the table
itself, which is searchable whatever its rows' class (see "Database tables").

### Everything an agent can read

The catalog covers stored text; the inventory (`search/inventory.rs`) covers
addresses. It gives every resource kind of the contract registry, and every
readable thing outside it (project files, library definitions, help pages,
commit messages, offered catalog items, node scratch, app logs), one line:
indexed as a named content type, or not indexed with its reason in one
sentence. Both are `match`es with no wildcard arm, so a new resource kind
does not compile until it has a line. Its tests hold every indexed line to a
public kind, require every public kind to be claimed, and index one document
of each content type through the real drain to check that the address a hit
carries parses to a kind whose line claims that type.

Indexed content, by public kind:

| Content | Kind and address | What is indexed |
|---|---|---|
| Issues | `issue`, `cairn://p/P/N` | Title; body is the description and a `labels:` line. Issues keep no status history. |
| Issue comments | `comment`, `cairn://p/P/N/comments/S` | The comment; title is its author class. Comments attached to a thread rather than an issue are not indexed yet. |
| Posts and post comments | `post` and `comment`, `cairn://posts/ID` | The post or comment. |
| Tenets | `tenet`, `cairn://p/P/tenets/N` | Statement and rationale in force, including errata folded into the rationale, and once answered the verdict and its comment. Earlier revisions and evidence are below. |
| Artifacts | `artifact`, the node's or task's `/artifact` | Every stored version, each its own document at the artifact's one URI. The title is the artifact's string `title`, else its type. The body is `content`, else title and `body` together (PR bodies, reports), else `summary`, else the title. A ranked read shows one hit per artifact, labelled when the best match is in an earlier version. |
| Chat transcripts | `chat_turn`, `.../chat/turn/T` | The `content` of `user`, `assistant`, `tool_result` and legacy `text` events, archived history included. Tool inputs, thinking, `user:seed`/`launch`/`continuation` briefings and read results are not indexed. |
| Messages | `message`, `cairn://p/P/messages/N` | Directs, issue-channel, thread-channel and project-board messages. A channel message is placed in its channel's project; a direct takes its first recipient's project, issue and thread. The title is `from SENDER to RECIPIENTS`; the role is `system` for machine notices (`system`, `main cadence`, `default-branch watch`, `route:*`). Otherwise it comes from the sender's identity, never its display label: a message an agent run sent is `agent`; a message with a stored appearance is `operator` when the appearance's principal is a human or a machine (an enrolled remote device sends as the machine the desktop resolves to) and `agent` otherwise, where `agent` means only "not the operator" for an external principal such as a served-API client or an ingress correspondent. Counting every human principal as the operator holds while an install has one operator; senders who are other humans would need a check against the principal the desktop resolves to. A message with neither a run nor an appearance keeps the sender-name match: `operator` in-app, `operator via …` through a channel, and `external` on a thread's opening are `operator`, and anything else is `agent`. Rows indexed under the label-only rule are re-queued by the `messages-sender-identity-v1` backfill. A message is found from its sender's and every recipient's thread and issue. |
| Resource notices | `notice`, the annotated executor or rebase page, else `cairn://p/P/notices` | Authored standing notice text. The address is always a page that renders it. |
| Operator run requests | `request`, `cairn://requests/N` | Titled by the first line of its first rationale; the body is the kind, the command and every rationale, without command output. |
| Questions to the operator and answers | `question`, `.../NODE/questions/SEG` | Question text, option labels and answers for answered or withdrawn questions. |
| Threads | `thread`, `cairn://p/P/t/THREAD` | Name, jurisdiction and definition. |
| Thread database rows | `thread_row`, `cairn://p/P/t/THREAD/db/TABLE/PK` | Every row of a thread table with a single-column primary key, text columns as `column: value` lines. A table without such a key has no row address and is not indexed. |
| Project files | `file`, `file:PATH?branch=main` | Each project's default-branch tree, read from its object store at a commit: the files `read` shows (no symlinks, nothing git ignores), less any path under a read refusal or a sandbox deny entry, less binaries (a NUL byte in the first 8 KiB, or not UTF-8), less data and generated files (lockfiles, minified bundles, source maps, test snapshots, JSON/JSONL/CSV/TSV over 64 KiB, anything over 1 MiB) and whatever the project's own `.cairn/searchignore` (gitignore syntax, read from the indexed commit) lists. At most the first 512 KiB of a file; a cut file's title says so. The title is the path, so `in=title` finds a file by name. Found only by a caller whose run is in that project. |
| Library definitions | `skill`, `agent`, `addon`, `workflow`, `response`, `route`; `cairn://skills/ID` and the like | The definitions in force in each scope (every project, and the workspace as the empty scope): rows `LibraryRoots::list` marks Active, so an untrusted project layer, a shadowed definition, a pack collision and an item a pack offers but nobody installed never enter. The body is the definition file (`SKILL.md`, the agent, addon, response or route file, a workflow's `workflow.yaml`), capped like a file. A search finds one scope's definitions: the project it names, else the caller's run project, else (for a caller with no run) the workspace's. A project's hit addresses `cairn://p/KEY/skills/ID` (and the like), which opens that project's definition whoever reads it; a workspace hit keeps the bare `cairn://skills/ID`, which means the workspace's for the run-less caller it is shown to. A project skill can be both a `file` hit (the default branch's text) and a `skill` hit (the text in force). |
| Help pages | `help`, `cairn://help?kind=SLUG` and `cairn://help` | One page per resource kind, generated from its contract: name, address, description, its own read keys, its mutations and their keys, its related links. The read filters every affordance repeats (grep, context, paging, output mode) are on the general page only, with the read catalog and mutation reference, so a search for them does not return a page per kind. Workspace-scoped, so every caller finds them. |
| Database tables | `db_table`, `cairn://db?table=NAME` | One document per table of the application database: its schema and its catalog sentence, never a row. Workspace-scoped; a caller that may not read `cairn://db` finds none. Scratch manifests, blob references and transfer pins have schema descriptions only; their rows are not indexed. |

### Database tables

An agent looking for the table that holds something rarely knows its name, so
each table is a document found by what its rows are. The title is the name and
the catalog's sentence. The body adds the address of the resource that renders
the rows, where one exists (`cairn://p/PROJECT/N` for `issues`), whether the
rows belong to a project (the rule project export and deletion are audited
against, `cairn_core_base::projects::ownership`), each column with its type,
key position and time unit, and the foreign keys in both directions.

Only the sentence, the time units and the row address are authored. They live
on the table's one `SEARCH_CATALOG` entry, and a test fails when a table has no
sentence, when a time column whose name does not state its unit has none, or
when a unit names a column that is gone. That test knows a time column by its
name (`catalog::is_ambiguous_time`), so one with an unusual name, such as
`retry_not_before`, is given its unit by hand. A column whose rows disagree says so
(`TimeUnit::Mixed`), and one nothing writes says that (`Unwritten`). Everything
else is read from the schema by `sql_schema::schema_projection`, whose types
name each field it takes, so rows, counts, defaults and DDL have no way in. A
table of credentials is therefore as findable as any other, while its rows stay
as protected as before. `cairn://db` prints the same sentence and units.

Three things are deliberately not table documents:

- **A thread's own tables** (`cairn:~/db`) are made by agents at run time, so no
  migration could hold them to a sentence. Their schema reads at
  `cairn:~/db`, and their rows are indexed as `thread_row`. The `thread_obj_`
  runtime family in the application database is left out for the same reason.
- **The search views** (`documents`, `thread_rows`) are the vocabulary of
  `sql=`, not stored tables, and are described at
  `cairn://help?kind=workspace-search`, itself an indexed help page.
- **Indexes and views** answer no question about where something is recorded.
  A table's indexes are listed at `cairn://db?table=NAME`.

Engine tables and the migration ledger are outside the boundary the
`cairn://db` overview draws, and so outside this one.

### Sources outside the database

Help pages are not rows, so no trigger queues them. They come through the
index's one path for text outside the database: an `ExternalSource`
(`cairn_db::storage`) registered on the index at startup
(`search/sources/`), fed by `search_outbox` rows whose `source_table` is the
source's own. An `upsert` or `delete` names `{scope}:{key}`; a `resync`
names a scope, re-reads it and deletes the keys it no longer lists, so a
delete of an absent key is a no-op. A scope is a project id, or empty for
the workspace, and it is the documents' `project_id`, so the drain's project
authority covers them as it covers rows. A full rebuild reads every
registered source, so a rebuild never drops them. A source that cannot be
read leaves its entry pending for the next drain, since its marker already
moved and nothing else would queue the work again; the rest of the batch
applies. An entry for an external source not registered yet (the orchestrator
registers some after startup) also stays pending; it is never read as a delete.

### Two rings: records, then documents

Records (issues, comments, messages, transcripts and the other rows) are
short and authored; documents outside the database (files, help pages,
library definitions) are long natural text. One index holds both, but
they are never one ranked list, and never one table of statistics: seven
thousand files would otherwise decide which words count as distinctive for
an issue, and take the first page from the records an agent was looking
for. So every index search is a records search or an outside search
(`Group` in `search_index/group.rs`): a search that names only outside kinds is
an outside search, any other is a records search and never returns an
outside document. Each is scored by BM25 on its own group's document
count, token counts and document frequencies, and judged distinctive on
the same counts. The records group's figures are the whole index's less
the outside group's, which is small. Document counts and document
frequencies are exact; the token totals behind BM25's average field length
are not, because the index keeps each document's field length quantized,
so a records search can score slightly differently from a records-only
index. The evaluation set holds the same top-3 with every help page and
the repository's files present. The outside group's totals are counted
once per index generation and shared by every search until the next
commit.

A ranked read shows the records as its list, as before, and the outside
kinds after it under their own heading (`Also in files, help, the library
and database tables (5 of 41)`), with their own ranks and a `kind=` that searches only
them. The section shows on the first page and holds five hits; that length
is not yet fitted to cases whose answer is a file, help page or definition.
Naming only outside kinds makes them the list, with no section; naming
both puts the records in the list and the named outside kinds in the
section. The SQL `hits()` follows the same rule: it ranks records unless
its filters name only outside kinds.

Table documents are short, which BM25 rewards, so in a list that mixes them
with other outside kinds each one yields a single place (`TABLE_YIELD`). The
rings already keep tables out of the record list; the yield only settles the
section. A search for tables alone keeps the scored order. One place is the
smallest demotion: each further place lost answers to table questions faster
than it freed slots.

Transport registers help and database tables when it initializes the index; the
background drain sweeps both about once a minute. Each has a workspace marker
hashing its generated documents, so a migration or an edited sentence changes
it; the sweep queues a resync before recording a changed
marker in `search_source_cursors`. The orchestrator registers library
definitions and project files after startup reconciliation of default-branch
advances. Their refreshes compare and move each scope's marker in the same
transaction that queues its work. The marker tracks queued work, not the
completion of the drain.

Project files do not wait for the sweep. Their marker is the default-branch
commit a project is indexed at, and the source reads documents at that
commit. A refresh resolves the default branch as `read` does, from the
bookmark in Cairn's own store, diffs the marker against it in the object
store, queues an upsert or delete per changed path and moves the marker in
one transaction, so a drain never reads new entries at the old commit. The
move is a compare-and-swap: a refresh that read an older head loses to one
that already moved the marker, re-reads, and diffs from there, so the
marker never goes back. With no marker, or when the diff cannot be read or
a `.gitignore` or `.cairn/searchignore` changed, it queues a resync of the
project. A refresh runs after every default-branch advance is installed
(Cairn's own merges, and an observed advance once its bookmark is
reconciled), once at startup (a new project's first index), and about once
a minute for every project, which catches an advance whose notification
was missed. The bound is 60 seconds from the advance reaching Cairn's store
to the merged file being findable. A rebuild
forgets the marker of any source not registered when it ran (the
orchestrator registers files after the startup rebuild), so the startup
pass re-indexes it rather than trusting a marker whose documents are gone.

Library definitions are swept by the orchestrator about once a minute. A
scope's marker hashes its layers (the project's trust included) and the
size and time of every listing input `library::list_inputs` names, so a
definition written to disk, removed, or put in or out of force by a trust
change is findable within about a minute. A project search and a search
with no project each see one scope's definitions: the index holds the
others behind a must-not clause, as it does other projects' files, because
a project scope also includes the empty project id that workspace posts
share.

### Files and your branch

File hits come from the default branch only. A hit addresses
`file:PATH?branch=main`, the default branch's current file, which can differ
from the indexed text for a moment after a merge, so it is never called
exact. When the caller's branch changed that path, the hit says so and names
`file:PATH`, the caller's own text. A file that exists only on the caller's
branch is not found. Branch trees are many, short-lived and mostly copies of
the default branch; a branch's own changes are its agent's own, listed by
`cairn:@/vcs/diff` and searched exactly by a `pattern`. The default
branch is the shared picture an agent lacks.

A `file:` address cannot name another project, so a caller finds only its
own run's project's files: the index holds other projects' files behind a
must-not clause, and the `documents` view filters them out. A caller with no
run project, and an enrolled API client, finds no files; a search for kind `file`
says so in a note below its results. At query time each file hit is re-checked against the
read refusals and the current deny list; a refused path is dropped and an
idempotent delete of its document is queued.

Not indexed as standalone documents in the application database.
**never** is a decision, with its reason. Where to look instead is the
address given.

| Content | Where to look | Status |
|---|---|---|
| Thread eras and compaction overviews | `.../NODE/eras/SEQ` | Never: Generated summaries duplicate transcripts indexed as `chat_turn`. |
| Buckets | `cairn://db?sql=` | Never: Bucket text is grepped at its own address; listings describe storage. |
| Scoped tool definitions (`thread_tools`, `node_tools`) | `cairn:~/tools` | Never indexed. Owner-scoped executable definitions can contain sensitive commands and defaults. |
| Thread records in the application database | `cairn://db?sql=` | Never indexed as application rows: thread-row search reads the same tables through each thread's own scope and addresses rows under that thread. |
| Run request report receipts | the request | Never: the report JSON holds command output. |
| Permission asks and decisions | `.../NODE/permissions/SEG` | Never: The transcript records what was done with the tool-input JSON. |
| Check observations and failures | `cairn://p/P/check-observations/N` | Never: Per-run rows repeat failures; cairn/10227 tracks search by deduplicated signature. |
| Main-incident evidence | the incident's issue | Never: Filed bodies are indexed as comments, and unfiled rows are pending work. |
| Living impact edges | `cairn:~/relevant` | Never: File pairs inform relevance rankings and have no address of their own. |
| Route decision feedback | the route's history | Never: Verdicts and sparse notes have no rendering address. |
| Wake reasons | `.../NODE/wakes` | Never: Wake records hold scheduling metadata and SQL conditions. |
| REPL exchanges | `.../NODE/repl/SLUG` | Never: Exchanges hold code and output, while the transcript holds the prose. |
| Inbound channel text | `cairn://channels/P/C` | Never: External sender text is excluded until channels has a visibility rule. |
| Operator messages | the operator transport conversation | Never: Historical rows are retained for export and attribution of old sends and replies. |
| Inference draft rationale | `cairn://inference/...` | Never: Machine-generated rationale has no rendering address. |
| Attachments and images | `cairn://p/P/N/images/K` | Never: Names and hashes do not describe the images, which are read at their issue address. |
| Tenet revisions | `cairn://p/P/tenets/N?revision=R` | Never: the revision in force is the tenet's own indexed text, and earlier revisions are its history, read at the tenet. |
| Tenet evidence | the quoted source documents | Never: evidence quotes documents that are indexed themselves. |
| Tenet structure | `cairn://p/P/tenets/N` | Never: what a tenet governs and the tenets it balances are display and blast-radius metadata read at the tenet, not documents. |
| Cut-resume ledger and pending pack mappings | The cut turn and its transcript audit events | Never: recovery state is not indexed as a second copy of transcript evidence. |
| Check bookkeeping | `cairn://p/P/check-observations/N` | Never: audit findings, caches, rosters and lanes are regenerated per observation. |
| Notifications | the ask, question or failure each points at, for the operator or (a child thread's own) for its parent | Never: machine pointers. |
| Fact log and route firings | `cairn://p/P/events/ID` | Never: one machine record per state change of things that are indexed. |
| Wake subscriptions | `.../NODE/wakes` | Never: machine state. |
| Todos | `.../NODE/todos` | Never: working lists written through tool calls, readable in the transcript. |
| Roadmaps | `cairn://p/P/roadmaps/SLUG` | Never: a project has few, found at `cairn://p/P/roadmaps`, and the issues their slices hold are indexed. |
| Metrics | `cairn://p/P/metrics/NAME` | Never: definitions, readings, alert transitions and issue criteria are structured data, queryable in `cairn://db`. |
| Execution output | `.../terminal/SLUG/output`, `.../batches/REQUEST/items/N/output` | Never: bounded machine output, searchable by grep in the direct read. |
| Service logs and workflow records | `cairn://p/P/services/S/log` | Never: machine log lines. |
| Bucket objects, blobs and uploads | `cairn://db?sql=` | Never: path bindings by content hash, the install's blob inventory and upload leases are machine records with no text to find. |
| PR title and body | the node's `create-pr` artifact | Never: the same text is indexed as the artifact. |
| Task and launch prompts | the task's chat | Never: a full prompt per launch, the same text as the task chat's seed. |
| Queued operator input | the transcript | Never: delivered into the transcript as user events. |
| Message edits and operator deliveries | the transcript | Edit records are audit state. The delivery ledger verifies authored chat text and does not create separate results. |
| External channel outbound | the message or question it rendered | Never: renders content that is indexed. |
| Stream buffers and injections | the transcript | Never: transient buffers whose text lands in events. |
| Skill prompts and configurations | `cairn://skills/ID` | Never here: derived from skill files. |
| Supersession reasons and run errors | the execution or run | Never: audit and machine error text shown on its own surface. |
| Credentials | none | Never: secrets or credential-bearing rows. |
| Antigravity profile operations | none | Never: `agy_profile_operations` journals sign-in and removal phases for recovery, with no authored text. |
| Executor, fleet and model records | `cairn://executors`, `cairn://models` | Never: machine state, read live. |
| Embeddings, history tiers and caches | none | Never: indexes, catalogs or blob stores of content indexed elsewhere. |
| Everything else | `cairn://db?sql=` | Never: scheduler, queue, cursor, ledger and configuration state with no authored text. Each table is named in the registry. |

Not indexed, outside the database:

| Content | Where to look | Status |
|---|---|---|
| Library items a pack offers but nobody installed | the pack's catalog | Never: offered, not in force. |
| Commit messages | `cairn:@/vcs/log?grep=` | Later: needs a decision on which branches. |
| Node scratch | the node's scratch | Never: working space, deleted when its owner resolves. |
| App logs | `~/.cairn/logs` | Never: machine noise that may carry secrets. |
| Bug-sink reports | the bug API | Never locally: not held by this install. |
| Archived history | its chat address | Indexed: packs are reconstructed into `chat_turn` documents. |

## The search verb

Read is to look at, search is to look out: `search` finds addresses and `read`
opens them. A call carries `items`, which run together, eight at a time, and
answer in input order under the read budget. One
item looks for one thing in one place and keeps one record, so a failed item
leaves its neighbours whole.

| Field | Looks for | Answers with |
|---|---|---|
| `query` | Words, ranked | The best matches |
| `pattern` | A regex over file contents | Every match |
| `ast` | An ast-grep pattern over code | Every match |
| `glob` alone | Files by name | Every match |

The reply says which of the two contracts it carries. Ranked and exhaustive
results never share a list: one is an estimate of relevance and the other is a
set a rename can rely on.

`scope` says where a `query` looks:

| `scope` | Where |
|---|---|
| `project` (default) | One project's corpus, plus workspace posts; the workspace for a caller with no project |
| `here` | A home: from a thread, the thread's own chat, its database rows and every document of the issues beneath it; from an issue node or task, that issue's history. Database tables are found from any home |
| `workspace` | Every project |
| `web` | The configured web provider (see "Web scope") |
| `files` | Project files alone; `path` and `glob` narrow a query to files too |
| A project, issue or thread address | That project, issue or thread |

`pattern`, `ast` and `glob` search the caller's branch at its current commit, or
`revision`, and the reply names the commit. A `query` sees files as indexed from
the default branch (see "Files and your branch").

```
search({items:[
  {query:"merge queue ejection"},
  {query:"retry logic", kind:"chat_turn", role:"assistant", scope:"workspace"},
  {pattern:"fn eject", path:"src-tauri", glob:"*.rs", output_mode:"content"}
]})
```

SQL over the same corpus is a `read`, since a statement names views the caller
already holds. It is served at one address per scope:

| Address | Scope |
|---|---|
| `cairn://p/PROJECT/search?sql=` (`cairn:@/search?sql=`) | One project |
| `cairn://p/PROJECT/N/E/NODE/search?sql=` (`cairn:~/search?sql=`) | A home |
| `cairn://search?sql=` | Every project; `project=KEY` narrows to one |

The corpus is issues, comments, artifacts, messages, chat turns (one document
per indexed transcript event), posts, tenets, thread-database rows, help
pages and database tables (see "What search covers"). The `kind` vocabulary is those names in the
order of `SearchContentType`, from which the resource derives both the
accepted values and the `kind` help: `issue`, `comment`, `artifact`,
`chat_turn`, `message`, `post`, `tenet`, `thread_row`, `thread`, `question`, `request`, `notice`, `help`, `file`,
`skill`, `addon`, `agent`, `workflow`, `response`, `route`, `db_table`.

A scope is a set of documents, not of rows: a message counts as inside a
thread or issue scope when its own thread or issue is in scope, or when one of
its parties' is (its sender's job, and every recipient's). The index writes a
message's party threads and issues as extra values of its multi-valued
`thread_id` and `issue_id` fields, so a term filter matches any of them, and
the metadata file records them in `search_document_parties`, which the `sql=`
views' scope predicate unions in.

### Two questions

A `query` answers *where should I look*: a ranked list of places, with adjacent
turns of one conversation merged into one place. It is lexical by default.

The body starts with the first place. Each place is two lines: the address,
the thing's name, its time, then role, turn span and match count where they
apply; then an excerpt. The name is the indexed title for the kinds whose
title is a name (an issue's title, a tenet's statement, a post's title, a
message's sender and recipients, a definition's `name: description`, a help
page's label, an artifact's title or else its type), capped at about 130
characters, and omitted when the address already says it (a file's path). A
comment, chat turn or thread row has no name: its title only labels its kind. The kind itself is printed only
when the address does not name it, which happens where the index falls back to
an issue's or project's address (a comment without its number, a message
without its own). The excerpt is left out when the name already says it, and
loses the name from its start when it opens with it (a tenet's body begins with
its statement).

An excerpt is plain text: no markup, no entities, whitespace runs as one space.
Where it starts or ends inside its document it is cut at whitespace and marked
with `…`, so a word, identifier or address appears whole or not at all. The
index hands each excerpt over with the byte ranges of the query's words; a text
reply prints it unmarked, since the reader wrote the query and the excerpt is
already centred on the match, and the app's palette highlights the ranges.

The reply's header states the total (`[6 of 41 hits]`) when the text lane
ranked every matching document; a ranking that stopped at its depth, and every
`semantic` search, whose meaning lane has no total, say `6 hits; more follow`.
What the addresses do not carry follows the places as notes: the matching rule,
why a search for kind `file` found no files, and why a blended search answered from
text alone. A page with no places says `No hits.`, then its notes. `semantic:true`
fuses in the meaning lane, which costs about a second for the
query embedding, so it is opt-in rather than the default an agent pays on every
lookup. A quoted phrase or an `order` by date keeps to the text lane, and the reply
says so when `semantic` was set. Filters (`kind`, `since`, `until`, `issue`, `thread`, `role`, `authored`, `title_only`)
push down into the index as zero-score clauses, so filtering never perturbs
ranking. Times take epoch seconds, a `YYYY-MM-DD` date (the whole day for
`until`) or RFC 3339.

`order` chooses what comes first: `relevance` (the default), `oldest` or `newest`.
The first mention of a phrase is one call:

```
search({items:[{query:'"Sir Kernel"', scope:"here", order:"oldest", limit:5}]})
```

(see "Order by date"). To page one transcript in order with every match in its
setting, read `cairn:~/chat?grep=Sir Kernel&head_limit=2`: `grep` covers every
message, tool input and tool result of that chat, oldest first, or newest turn
first with `latest=true`.

A `read` with `sql=` answers *how much, where, and when*: counting, grouping and joining
that a ranked list cannot. It runs one read-only `SELECT` or `WITH` over:

- `documents(key, uri, kind, project, issue, node, turn, thread, role, title, body, created_at)`;
- `thread_rows(key, uri, thread, table_name, row_key, row, created_at)`;
- `hits('query'[, 'filters'])(key, rank, snippet)`, the ranked index as a table
  to join on `key`, whose filter string joins `kind`, `since`, `until`, `issue`,
  `thread`, `role`, `in=title`, `authored=operator` and `order` with `&`.

The statement runs against `cairn.search.db`, the metadata file beside the
Tantivy index, never the application database, so a heavy statement cannot
block a write and no application table is reachable. The planner's table-name check keeps the curated views as
the contract; the separate metadata file is what isolates the application's
tables. The planner admits only
the views, `hits()` and the statement's own CTEs; the views are CTEs it
prepends, and they carry the scope and grant predicates, so a statement cannot
widen either. Names are not stored in the metadata: `project` and `thread` are
today's names, joined in per request from a small literal table, which is why a
renamed thread's documents answer to its new name.

`body`, `snippet` and `row` are **lazy**: the statement runs with a sentinel in
their place and the reader fills the surviving rows afterwards (bodies and
snippets from the index's stored text, rows live from the thread's database).
That is what keeps a `GROUP BY` over a hundred thousand documents from reading
a hundred thousand bodies. The cost is a rule: a lazy column may appear only as
a bare item of the outermost select list (an alias may name it, and is then
refused anywhere else, as are `ORDER BY`/`GROUP BY` ordinals in such a
statement). For a model-facing read, a statement selecting one must also end
in `LIMIT n` with `n` at most 100; code reads have no such size restriction.
A sentinel is only a key, so the statement could forge one; hydration
therefore fills a placeholder only for a key the scope and grant admit
(`eligible_keys` in `search/sql.rs`), and leaves any other NULL.

Both modes page in records. `offset` and `limit` choose the page (hits for
a `query`, rows for `sql=`), the reply reports whether more follow, and a reply the
read budget cuts continues at the first hit or row it did not show, never a
line count further on. A live ranked page re-ranks from the top, so a model-facing
search pages at most 900 hits deep; but a search's own next page continues its
kept ranking (see "Kept searches") rather than searching again. A `sql=` page
re-runs the statement and skips `offset` rows before hydrating only the page.

A model-facing read returns 50 SQL rows by default and 200 at most, or 20
ranked hits by default and 100 at most. Each `hits()` call contributes at most
1,000 keys, with a note when more matched: the best ranked, or the oldest or
newest when its filters carry `order`. A `limit` above its maximum
is refused naming the maximum rather than clamped.

A read from code uses the same renderer without those default or maximum
counts: absent `limit` means every hit or row, and a supplied positive limit
is exact. Ranked and SQL offsets have no code-side ceiling. Each `hits()`
call joins every match, so code-side aggregates count the full matching set.
The 5 s statement execution bound still applies to both audiences.

### What a caller may see

Search returns only what a plain read would. Reads are workspace-open, so a
workspace search shows every project. An enrolled API client's read grant
covers rendered resources, not storage. Search excludes `thread_row` and
`db_table` hits for those clients and refuses SQL that names `thread_rows` or `row`. Local
callers using installation credentials, including relayed processes without a
run, can search thread rows because those credentials allow direct reads of
thread databases. Every body, snippet and row the reader hydrates passes
through the secret scrubber before it is rendered.

A kept search (`cairn://searches/<id>`) adds no access rule. Whoever could run
the search in its scope can read its record, and nobody else gains anything:
the reader's grant applies to every kept row, so a kind it excludes keeps its
rank as `(hidden: not readable by this client)`; an outside client is refused
a record whose scope it could not search (a web search, for one); a file search
is read only by the operator or a run of the project it searched; and a record
whose project has been deleted reads as gone.

### An exhaustive reply is one page

A `pattern`, `ast` or `glob` search always runs to the end, and its reply states
the full count of matches and files. What it shows is one page: 30 matches when
results are lines (`content`, `ast`), 50 files when they are files. The sizes
live in `SearchItem::exhaustive_page` (`cairn_common::search_call`), and the kept
record pages by the same ones. A `limit` replaces the default, and a search from
code that names none shows everything.

### Kept searches

Every search is kept as a dated, addressed record,
`cairn://searches/<id>`, and the reply names it. A ranked search ranks at least 100 places deep whatever page it
shows, and keeps those top 100 as an ordered list of addresses with their kind.
A `pattern`, `ast` or `glob` search keeps every match up to 10,000
(`MAX_KEPT_MATCHES`), each as its path and line offset. The commit searched is
held once, in `search_reads.revision`, so a kept line number points at the text
it matched; a kept address with its own `?branch=` is read at that commit. The reply counts every match
whatever was kept, and a record that stopped at the bound says so. A search that
listed or counted files keeps one entry per file, so its pages continue in the
unit its reply showed. A search asked to start past the bound keeps the 10,000
matches from there.
The record answers "what did that search return" after the session that ran
it is rebuilt, and can be handed to a sub-agent as is. The reply's next page
continues at the record (`cairn://searches/12?limit=20&offset=20`) instead of
ranking again, so page 2 is ranks 21 to 40 of the same ranking even if the
corpus changed in between. Any page that starts inside the kept ranks
continues at the record, however the read budget cut it; past the kept ranks
the record says so and offers a fresh search with that offset. Running the
same search again is a new search with a new id.

The places of the section after the records are kept too, at negative ranks (-1
is the section's first), so an open of a file, help page or table found there
is recorded. They are not part of the kept list: a kept search reads and
counts the positive ranks only.

No result text is kept: a file match's line is read from the commit searched,
and `around=N` (50 at most) adds the lines beside it. File matches render as
a live reply does, `line:text` under one `file:` heading per file, with the short
commit in the header. Each match is one unit of paging, so a page that starts
partway through a file repeats its heading. A ranked result's address is its only identity: reading a
kept search renders each address with its title and date as they are now,
found from the address alone with keyed lookups: a post or post comment by the
index key its id determines, anything else by its project key, at most two
thread lookups for a thread-shaped path, and a seek on the address the
metadata file stores (`project_id, uri_base, uri_tail`, through
`search_documents_uri`). Nothing enumerates projects or threads. An outside
client's listing omits the searches whose record it may not read (web
searches). An index
rebuild therefore changes nothing a kept search shows, and a result whose
document is gone keeps its rank and reads `(gone: no longer indexed)`. A
renamed thread or project changes its documents' addresses, so a result kept
under the old name reads as gone. There is no excerpt: the record is a list to
navigate, and the reader opens an address for its text. Its header names the
query, scope, mode, when it ran and by which home ("the operator" for a
run-less read), and how many of its ranked places were kept; `offset` and
`limit` page the kept rows with a live search's defaults. Every reader gets one
page, because a record can hold 10,000 matches: a read from code may name any
`limit`, and an agent's is 100 at most. In the app, a kept file search opens 100
results at a time, and a line number expands the lines around it in place.

A web-scope search keeps result URLs, not the query or provider text. A
search that sends its query to the web automatically omits the query from
the local record and names a separate kept record for the web results. The
local ranking stays intact. Kept web results render as URLs marked external. `sql=` statements are
not kept, nor is the desktop palette's search-as-you-type.

`cairn:~/searches` (canonically `cairn://p/P/N/E/NODE/searches`, or a
thread's `cairn://p/P/t/THREAD/searches`) lists a home's searches newest first;
`cairn://searches` lists every one, narrowed by `project=KEY`, `node=URI`, or
`contains=` (a substring of the query).

The orchestrator remembers each run's last eight kept searches for two hours,
as their results' addresses. When the same run then reads one of those
addresses (in any page or view of it, canonical or home-relative), the read
marks that result `opened_at` with its rank; an open seen before the search's
record has committed is held and written, with its first time, when it does. A
sub-agent's reads are its own
run and do not count, and the memory does not survive an orchestrator restart,
so opens after one go unseen. `bench/search-latency/stored.ts` answers, from
the two tables, which searches led to an open and at what rank, which led to
none, and which were asked again in other words.

The retired spellings (`cairn://p/PROJECT?search=`, `cairn://posts?search=`,
`/issues?search=`) are refused with a message naming the search resource.

## App navigation

`src/components/navigation/` owns one navigation surface, `NavigationSession`,
shown in two hosts: the Cmd+K dialog (`NavigationPalette`) and a workspace pane
(`SearchPane`, Cmd+Shift+K). The host decides what choosing, placing and
dismissing do; everything else is shared. In a pane, choosing a placeable result
swaps that pane to it, placing and dragging leave the search mounted, and clicking
a bar in an agent card's skyline opens the detail at that moment inside the pane.
Each session scopes its element IDs, and a pane's Escape acts only while that pane
is focused. How a pane remembers what it replaced is in
`docs/issue-workspace-hierarchy.md`.

The results page and interactive detail are mutually exclusive. An empty query shows individual live
agents, including agents awaiting an unanswered question or permission, rather
than a recent-issues list. Surviving cards retain their opening order as activity
changes; new cards append deterministically. The census aggregates authorized
private and open team databases on this runner. Team-prefixed resource IDs and
project context remain intact; retained private copies are excluded by backend
authority checks. Only visible cards subscribe to session skyline summaries. Full transcript views mount only in detail.

`src/lib/navigationDestinations.ts` resolves known places, metadata hits, canonical
addresses and conversation hits into one destination contract. It preserves the
project identity and canonical address separately from the local detail route. Settings
visibility comes from the existing settings registry, evaluated in each actual
scope; selecting Inference opens the installation's settings even when a real
project is focused. Destinations without a lossless workspace conversion do not
advertise placement.

The palette also takes **commands** (`NavigationCommand`): things it does rather
than places it goes, such as **Add project**. The app passes them in; each is
ranked as a local destination by its label and aliases, has no route or
placement, and running one closes the palette without restoring focus, since
whatever the command opens takes it.

Local place and project-name filtering runs immediately. Bounded metadata reads
and debounced content searches query this runner across its authorized projects.
Destination matches always precede content matches, regardless of backend score.
Exact identifiers and useful name prefixes lead within that partition, with
workspace context and resource-keyed visit/update recency breaking ties. Selection
tracks explicit choices by identity rather than row position. Until the operator
chooses a row, Enter activates the current top result, allowing a destination to
replace an unchosen content default as metadata arrives. Responses for a previous
query are not activatable. Retrieval failures are distinguished from an empty answer.

Each opening owns its query, selection, scroll and detail navigation. Escape from
detail restores those results; Escape from results dismisses the overlay. Explicit
navigation and workspace transfer do not restore focus to the original editor;
ordinary dismissal restores both focus and selection. Message text and uploaded
attachment references belong to the resource's shared draft, so closing a detail
does not create or discard a separate composition. Search results use compact
flat rows, while the empty-query overview retains the agent-card grid. The panel
sizes to its results within a bounded scroll viewport; opening and selection do
not wait for entrance or layout animation. Cmd+K remains available above the
Settings home, including its editable fields; nested modal forms retain their
own reservation boundary and Escape ownership.

Issue destinations carry an explicit overview arrival intent. The detail host and
placed pane consume it once after hydration, so a saved job workspace cannot
redirect an issue result into a transcript, while subsequent drilldowns remain
normal navigation. Content arrivals retain the matched row or event identity in
the local route. Comment and message highlighting is scoped to the mounted
reading surface, rather than a document-wide lookup that could scroll a duplicate
pane. Project-message arrivals page the real Home timeline until the addressed
message is found or the history is exhausted. Post addresses resolve their owning
project before advertising placement; a projectless post URI is not an instruction
to show an unrelated project's timeline.

### Replica freshness and partial availability

Navigation metadata compares ordinary text with names and titles, not URI
schemes or internal identifiers. Address-shaped queries can also match the
scheme-less project path. Exact names, numbers and paths rank above prefixes;
literal infixes and scoped title-index matches (including stems) remain eligible
even for old, closed issues.

Physical team pulls do not fire receiver-side search outbox triggers.
`DbState` marks a replica dirty on pull without starting work. A content read
requests a coalesced background snapshot refresh, with at least 30 seconds
between refresh starts per replica. A read during an active refresh can request
one follow-up; pulls alone do not keep the worker running. It samples the dirty
generation before loading, so an older snapshot cannot acknowledge a newer pull.
The first hydration attempt can hold the initial content read. If that attempt
fails, subsequent reads return healthy databases' rows promptly while the failed
replica retries in the background. Warm reads use the last committed index.
Reads never ingest; the background outbox drain takes the index's operation
gate, preserving ordering between full snapshots and incremental writes.
A drain ingests only rows of the projects its database is authoritative for,
so a retained copy never replaces an owning replica's document, and a rebuild
collects every open database's documents before it clears the index. Posts
live in the private lineage, so a rebuild reads them only where the table exists.

Metadata, content and census aggregation isolate failures by database.
`get_navigation_availability` reports whether snapshots are refreshing and which
database/lane failed, without changing the result-array APIs. A successful query
clears its lane failure; snapshot failures persist until a successful refresh.
Only changes to the public availability snapshot emit a
`navigation_availability` database-change notification.

## What a document is

The index holds one document per source row: an issue, a comment, an artifact, a
message, a single transcript **event**, a post, a tenet, or a thread-database
row. Documents are fed by a database outbox that a background task drains
every half second (see [Database Layer](./database.md)); a search never drains
it, so a read never waits on the index's operation gate. Each indexed document
also gets a `search_documents` row in `cairn.search.db`, which is what the
search resource's SQL reads. Archived events are reconstructed before indexing
so compressed history stays searchable. The metadata row is written after the
index commit and before the outbox entry is acknowledged, so a replay after a
crash converges both halves. A delete whose document the index no longer holds
takes its project from the recorded row.

One drain applies at most 2,000 outbox entries (`DRAIN_BATCH`) and writes their
metadata in one transaction. The batch's documents publish in one index commit;
when the batch moves issues between threads, re-tagging the documents already
filed under them takes a second commit, so the two do not publish atomically,
and the metadata write follows both. It takes them in insertion order, not by
`created_at`, because triggers stamp that from their source row in seconds or
milliseconds depending on the table. Several entries for one source collapse to
the last. An upsert for a transcript event whose hot row has gone leaves the
index alone: if history eviction archived the row, its pack keeps the document;
if the row was deleted, its own delete op follows.

Every document's `created_at` is epoch seconds. Sources disagree (thread
tables are written by agent SQL, which may stamp milliseconds), so the time is
normalized once at ingest (`epoch_seconds`), and a document dated more than 30
years ahead after that is refused and logged rather than written, since it
would pass every `since=` and fail every `until=`. Nothing downstream guesses
units.

A source query whose document shape changes reaches rows already indexed only
when they are queued again. Rather than force a full rebuild (all-or-nothing,
and unable to resume), the migration that changes a shape seeds a
`search_backfills` row naming the source table and its last rowid. Whenever
the outbox is otherwise empty, the drain queues the next window of 2,000 source
rowids and advances that row's cursor in the same transaction, so live writes
always drain first, a crash resumes at the cursor, and a row queued twice
replaces its document by source key. A rebuild reads every source with the
current queries, so it marks every backfill finished.

`cairn.search.db` is a `LocalDb`, so the engine never checkpoints it on its
own, and an unfolded logical log is paid for in memory: opening the file
replays every unfolded row into the MVCC store, which holds it until a fold.
The search index therefore folds the file's log by the shared
`storage::fold_if_due` rule at a small threshold (`documents.rs`): when the
file is opened, between a rebuild's write batches, unconditionally when a
rebuild finishes, and after each drain batch.

The threshold is 8 MiB. Measured on a copy of a production file of 656k rows,
opening a 314 MiB unfolded log took 8.7 to 9.1 s and held 1.69 GB, about 5
bytes of memory per byte of log; the fold took 11.8 s, and the folded file
opened in 50 ms at 57 MB. At 8 MiB the log holds about 45 MB and folds in about
a third of a second. The main database's fold threshold is sized for its
writers' rate and would hold about 350 MB here; this file's writes are a trickle
once its rebuild is done.

That granularity is right for storage and wrong for answers. A conversation is
not an event; it is a stretch of them.

## Index upgrades

A search schema upgrade preserves the serving index and its companion metadata.
Ordinary search keeps running while an install-scoped operator request is open.
Queries that require the new schema report that the upgrade is pending. Leaving
the request open defers the work without discarding the ordinary index. Boot
checks metadata against the serving generation; it does not build the new
generation's authored-address index in the predecessor's metadata.

The approved action builds a separate generation from the source records,
including sources registered on the serving index after boot. It replays changes
that the serving index already acknowledged, first while drains continue and
then under the drain gate. New writes remain
in the ordinary outbox. Cutover excludes old-generation drains, publishes the
replacement pointer and directs new queries to the replacement. Each query
pins one generation for ranking, metadata and excerpts. If the build fails or
is interrupted before publication, the old index still serves. A restart after
publication opens the replacement; the old files are not overwritten in place.
Recovery recognizes a published replacement by its active generation as well as
its schema, since a fresh index can already be on the current schema.
Cutover is refused when more than 250,000 changes were captured during the
build (`UPGRADE_CAPTURE_LIMIT`); the prior index keeps serving.

The search index is a rebuildable cache, so inactive generations are deleted
only where no reader can hold them. A failed attempt deletes the generation it
built as soon as it fails, unless the pointer names it. Each attempt builds
under a fresh id, so without this, retries in one process would pile up full
index copies. A replaced generation stays on disk until the next startup,
because queries already in flight may still pin it and open its metadata
lazily. At startup, before the serving generation opens, the daemon deletes
every other generation directory with its metadata companions (`.db`,
`.db-wal`, `.db-log`): the predecessor and any build a crash interrupted.
This is safe because the daemon is the only owner of the data directory
(`orch.lock`). It matches only the exact names the upgrade writes, never
follows a symlink, and skips the sweep entirely when the pointer cannot be
read. A deletion that fails is logged and retried at the next startup. Until
that restart, an upgrade holds both generations on disk.

The build-change notice links the request as a
[deferred local upgrade](./cairn-orch.md#deferred-local-upgrades).

The metadata file is stamped with `SEARCH_SCHEMA_VERSION`, the shape its rows
were written for. A file stamped with another version, or left `rebuilding` by a
rebuild that did not finish, makes the index rebuild both halves, so a change to
the index schema or to what a document records bumps that version. A rebuild
stamps `rebuilding` while it rewrites the rows and writes the version only after
the last row is in.

## Query semantics: scored disjunction, ordered by coverage

A multi-word query is a disjunction with two alternative paths, either of which
qualifies a document. The words path takes every distinct word the corpus holds
as a `Should` clause and requires `1 + (words − 1) / 3` of them (integer
division, at most the word count): one of up to three words, two of four to six,
three of a seven-word question, so a long question is not answered by its filler
alone. The identifier path is one phrase clause per identifier, beside the words
path rather than inside it, so a document holding only an identifier qualifies
whatever the word floor. Requiring
every word in one document was an earlier behavior, and it made a whole class
of question structurally unanswerable: the words of a discussion are spread
across adjacent events, and no single event carries the phrase. Ranking, not
exclusion, is what filters.

One order decides why one hit outranks another. A place holding more of the
query's **exact identifiers** ranks first: a chunk written without spaces that
splits into several words joined by `_ : . / # $ -` (a test path, `cairn/7486`,
`stage:runtime`), matched as a phrase, so a record naming
`durable_suspend::tests::adoption::cancelling_…` outranks records that only
share `durable`, `suspend` and `tests`. Then a place holding more of the query's
**distinctive words**, each counted in any of its forms. Then **relevance**:
BM25 with title matches weighted 2× (`TITLE_BOOST`) and a recency term of
`0.5 / (1 + age / 30 days)`. A stretch of conversation
counts the words of its adjacent turns, or of its hits within ten minutes of
each other when its turns are not numbered; an artifact counts its best-matching
version; a closed duplicate sits directly below the issue it was closed into.

A word is distinctive when fewer than one document in a thousand holds it.
Coverage counts only those because the evaluation set showed counting every
word does harm: in a natural-language query, filler words (`of`, `the`, `when`)
bought as much rank as the words that carry the topic. An identifier forms a
tier only when its rarest word is held by fewer than one document in a hundred;
a commoner compound (`all-or-nothing`) still scores through its phrase but is
not counted. The collector counts both per document by gathering each counted
word's and identifier's documents once per segment, which is cheap precisely
because they are rare, and it does so before its candidate limit, so an exact
holder is never cut before places are built. Coverage is one bit per word or
identifier, so past 64 a query's trailing words take no part; identifiers keep
their bits.

A word's forms are found at query time, not indexed: the words in the term
dictionary that share its Snowball English stem, with an `-able`/`-ible` ending
removed first (Snowball keeps `pinnabl` apart from `pin`), at most 32, read from
at most 4,096 term-dictionary entries per field per segment (`FORM_SCAN_LIMIT`).
A number with a listed unit matches joined or apart (`256gb` and `256 GB`), and
a decimal does too: `1.5gb` gives `5gb` and the apart spelling `1 5 gb`, which
matches as a phrase so the decimal keeps its whole quantity. Forms score
at half weight, so the spelling the searcher wrote leads among places holding
as many words, and a word's distinctiveness counts the documents of all its
forms. Words under four letters, numbers, identifiers' words and commit ids are
not expanded. Because the analyzer is unchanged, the index needs no rebuild for
any of this; the cost is the term-dictionary reads at query time.

Duplicate closures are read from `issue_duplicate_resolutions` at each issue's
current generation (see [Closing a duplicate](#closing-a-duplicate)) after
fusion, as the read's last ordering step, so plain and blended reads both obey
it. A duplicate whose owner did not match keeps its place; its own read names
the owner.

A word no document holds (a misspelling, a name never written down) takes no
part in the query at all, so it can neither match nor keep a document from
holding every word that can be held. A note below the ranked read's places
states the rule in force when it says something a reader would not assume:
`Ranked: all of antigravity, yardstick first.` when some place holds every
distinctive word, `Ranked: no document has all of …; most first.` when none
does, and `no document contains: autooptimization` for words that took no part.
A query with fewer than two distinctive words and none missing has no note.

Within a word, both the title and body fields contribute an exact term, and the
trailing word (the one the user may still be typing) and any commit id (7 to 40
hex characters with a digit, so a short sha finds a longer one; the analyzer
drops tokens of 40 bytes or more, so a full sha is never indexed) also
contribute a prefix-fuzzy term; coverage never counts a prefix. Title matches carry a
boost; a small recency term breaks ties between near-equal scores without
reordering meaningfully different ones. An excerpt runs to about 150 characters
before its cuts. A body over 32 KiB is excerpted from a 4 KiB window around the
first query word found in its first 256 KiB, rather than from tokenizing the
whole body, which cost up to a second on a multi-megabyte document.

### Quoted phrases

Words in double quotes (straight or curly) are one required clause: a document
qualifies only when its title or its body holds them together and in order, in
any case. Neither prefixes nor word forms apply, so `"Sir Kernel"` never finds
`KernelBench`. One quoted word is that whole word. The words outside the quotes
keep their ordinary matching and rank the documents that hold the phrase,
without excluding any. Matching is by token, so punctuation between the words
does not count: `sir-kernel` holds the phrase.

A quote opens only where a word is not already under way, so `5" x 6"` is plain
text, and a quote never closed or holding no word is ignored. The excerpt is
taken at the phrase. The filing lookup
(`issue_matches`) drops quotation marks from its query, because that query is an
issue's own prose.

### Order by date

`oldest` and `newest` rank by the document's date inside the index's collector,
which sees every matching document before the candidate depth applies, so the
first and latest mentions are found however weakly they score. Equal dates fall to
the document's source key, in the collector and in the list alike, so pages that
read to different depths slice one order, and the collector holds only the depth
asked for. Without relevance to sink a loose match, matching is stricter: every word must be present, in any
of its forms, and every identifier must match whole. Only a commit id still
matches as a prefix. A word no document holds takes no part and is named in the
note, as in a ranked search.

A stretch of conversation takes the address, time and excerpt of its first
matching turn (`oldest`) or its last (`newest`), and an artifact those of its
first or last matching version. Coverage and duplicate closures do not reorder the list, and the web is never asked.

Files, help pages, the library and database tables have no date. They are left
out, and a search naming only those kinds is refused.

### The asking turn is never a result

A search asked from a conversation leaves out that conversation's current turn
and the turns it merely continues (a resolved wait, an answered question or
permission, a retry) back to the prompt or message that started the ask. Those
turns hold the query's words because they are the request that caused the
search. The exclusion is by identity, as source keys inside the index query, so
the same words said in another conversation, a minute ago or not, still match.
Every scope applies it, and the semantic lane drops the same turns.

### Measuring the ranking

`bench/search-ranking/queries.json` is the ranking's evaluation set: real
multi-word searches agents ran, each with the hit its caller went on to read or
cite, the moment it was asked, and the events of the turn it was asked from.
`bench/search-ranking/needed.json` (cairn/9029) is its counterpart: records
someone needed, with the words they had in hand. `cairn-core`'s `search::eval`
ranks them two ways. `live_ranking_report` (ignored; point it at a copy of a
live index and a names file, no database needed) prints top-1 to top-20
accuracy, mean reciprocal rank and lexical latency for both sets, per source
for `needed.json`, with its ranked-low cases by id, the words that gained
forms, the identifiers, and the first-page places that hold a word only
through another form; it measures each query against the corpus as it stood
when asked. Run it at two commits on one copy to compare rankings, and
it can rewrite `corpus.json`, a skeleton of the top documents in which every
word the queries do not use is length-preserving filler. The skeleton test runs
with the suite and fails if top-3 accuracy falls below its recorded floor.
`tables.json` holds questions whose answer is a database table, most sharing no
word with its name. The same test holds a floor on how many a `kind=db_table`
search answers in its top five, and `table_ranking_report` (ignored) prints each
question's rank, alone and beside files and help, with the share of slots tables
take on the other two sets. The meaning lane holds transcript turns only, so
`&semantic` does not change where a table ranks. The
data stays under `bench/` because its queries and addresses belong to a private
workspace.

The stored-text ranking comparison (`scripts/search-measure.sh
--stored-text-ranking FILE`) rebuilds two indexes over the same offline database copy
(`CAIRN_SEARCH_MEASURE_COPY`) and the same external sources, both without remote packed transcripts. The
baseline omits question, thread, request and notice documents before indexing,
so the added documents cannot affect its term statistics. A copy may leave
out operator requests, so an agent's batch exports their text to FILE
(`--export-requests FILE`) and the comparison loads it into its disposable clone. It ranks the evaluation queries without
kind filters and again as asked, and reports accuracy, each query's rank before
and after, and the count of each added kind among its top 20. The added kinds
compete whatever their date: the cutoff at the time a query was asked would hide
most threads and requests. A further row applies that cutoff for comparison
and does not gate. It fails when top-three accuracy drops or when
questions, threads or requests are missing from the index.

## The filing receipt

Most duplicate issues are findable from the filer's own title, but few filers
search before filing. So every new issue's reply names the earlier issues of its
project that look like the same work, or work it builds on: the filer can link
one, or close the new issue as its duplicate. The receipt is advice. The issue
and any execution it starts already exist when it runs, and nothing it finds
can refuse, hold or undo them. A batch's filing receipts share one advisory
lookup and one wait, taken once its targets are canonical.

The lookup is the ranked read's own lexical lane (`search::resource::issue_matches`),
not a second matcher. It searches the issue's title against the issues of its
project filed before it, to depth 20, and leaves out the issue itself and its
parent. The gate (`issues::filing_receipt::GATE`) then reads what that lane
already measures: an earlier issue is shown when it holds at least five of the
query's words that fewer than 5% of documents hold, and at least three quarters
of those words. An issue the filing cites is skipped, because the filer named
it on purpose; the gates of the issue's executions count as its text, so an
issue the filing is held on is cited too. At most three are shown, in rank
order.

The gate was chosen on `bench/search-ranking/filing-cases.json`: the 71 issues
closed as duplicates over sixty days, a reproducible sample of other filings
from the same window, and the main-incident filings as a stress set.
`search::filing_eval` replays them against a snapshot of the index and
`filing-score.py` turns the replay into rates. On those cases the gate shows
the earlier issue for 25 of the 71 duplicates and shows anything at all for
6.9% (weighted) of ordinary filings, 13 of whose 22 were adjudicated as the
same work or worth seeing. Counting only the ranked read's distinctive words
found 10 of the 71 at a similar rate, which is why the gate's rarity is wider.

The replay reads from a snapshot of both the index directory and its sibling
metadata database (`<dir>.db`). It excludes the filing itself and later issues
inside the index query, before the rank limit, and records only the second,
page-cache-warmed pass.

### Bounded, and never queued

A reply waits at most 500 ms for its receipt, and the filings of one write
call share that one wait. The index call is synchronous, so it runs on a
blocking worker that holds one of four permits until it exits; when all four
are held the receipt says it did not look rather than queue behind them. A
lookup that misses the deadline is abandoned, not awaited. Its outcome is one
of three: the issues shown, nothing (no fragment at all), or "Possible earlier
issues were not looked up."

An agent's filing, through the issues collection or as a successor through an
issue's executions, carries the receipt as text in its reply and as
`receipt: {outcome, candidates}` in its data. The operator's create dialog asks
for it once through `record_filing_receipt` after the create and any start, and
shows the first candidate as a notification; an issue whose lookup is already
recorded answers nothing, so a later read never shows the hint. Route sinks and
inference profile generations file issues no one reads a reply from, and take
no receipt.

Every lookup is recorded in `issue_filing_lookups` (outcome, why it was
unavailable, the gate that decided, how long it took) with the issues it
showed in `issue_filing_candidates`, kept 180 days. Joined with duplicate
closures, these read live precision per gate.

### Closing a duplicate

`write` patch `{status:"closed", duplicate_of:"cairn://p/PROJECT/N"}` closes an
issue as a duplicate of an earlier one in its project. The owner is recorded in
`issue_duplicate_resolutions` by the same transaction that closes the issue,
keyed by the issue's resolution generation, and checked twice: before the
resolution touches anything, so a refusal leaves the issue open, and again
inside the transaction. An issue cannot name itself, an issue of another
project, an issue closed as its own duplicate, or a different owner than the
one already recorded; the same owner again is a retry. Reopening bumps the
generation, so the closure stays as history but the issue is no longer a
duplicate, and a later plain close does not inherit it. Both ends are issue ids,
so neither can come to name a different issue. An issue's read says "Closed as
a duplicate of" the issue it duplicates, and lists the issues closed as its
duplicates.

## Result shape: transcripts are hotspots

Issues, comments and messages are already places, so each hit is one row. An
artifact is one place across its versions: every version stays indexed
(removed text is exactly what someone searches for), and a ranked read keeps
the best-ranked version's excerpt and words, counts every matching version,
orders by the current version's time, and says `matched an earlier version, TIME` when
the best match is older than the current version. The `documents` view keeps
one row per stored version. Transcript hits are merged:

- Hits group by **job**, whose turns are numbered across all its sessions, so a
  stretch can run over a session boundary.
- Within a group they split on **turn distance**: turns close together are one
  stretch, and a wide gap starts a new one. Two discussions in the same node stay
  two places.
- An event recorded outside any turn has no number. In a ranked search, unnumbered
  hits of one conversation split on **time** instead: hits more than ten minutes
  apart start a new stretch, so months of a thread never rank as one place
  holding every word any of it held.
- Each span renders as one row carrying the **peak** hit's excerpt, the number of
  matches merged, and the turn range covered. A text span counts matching
  events; a span only the semantic lane found counts matching turns, since that
  lane retrieves turns, so its count says how much of the conversation was on
  topic.
- A span's rank is the peak hit's score plus a damped share of the rest, so a
  stretch where the query's words recur outranks a lone strong hit. This is the
  other half of the disjunction: the query lets partial matches through, and the
  span re-concentrates them where they actually cluster.

Because merging is lossy in row count, the index is asked for several times the
requested depth when transcripts or artifact versions can appear, subject to the
model-facing overfetch ceiling. A deeper ranked page still requests at least the
depth it needs. The merged rows are then ranked and paged.

## The semantic lane

The semantic lane retrieves by meaning. It exists because the text index cannot
reach a conversation whose words differ from the question's — asking about "the
scheduling fairness thing" finds nothing if the discussion said "starvation" and
"round-robin".

### The corpus is one vector per turn

A turn is the smallest stretch of a conversation that holds a complete exchange,
and that is why it is the unit. The two stores either side of it are the wrong
grain: `resource_embeddings` folds a whole session into one vector, so a long
session blurs every topic it touched, while a single event is a fragment of a
thought whose vocabulary only makes sense beside its neighbors.

Each vector is **one embedding of the turn's concatenated prose**, not a pool of
its events' vectors. The embed worker does compute a vector per event already,
so pooling would be free on the live path — and it is still the wrong choice,
because the corpus has to be built one way. Nothing persists those per-event
vectors, so backfilling history by pooling would mean re-embedding every
historical event individually, which is *more* gateway calls than one per turn,
not fewer. Pairing a pooled live path with a single-embedding backfill instead
would put two differently-constructed vector families into one cosine-comparable
space, and a query vector can only be compared honestly against one
construction. Embedding the turn as a document also gives the model the question
and its answer together, rather than a centroid that drifts toward the corpus
mean as a turn grows.

Turn text excludes tool results, which are bulk — file contents, command output
— that would swamp the subject. When a turn's parts do not fit the character
budget, short parts are kept whole and the remainder is shared among the long
ones, so a turn's conclusion survives as well as its opening.

Turn vectors ask for 256 dimensions as a preference (`Corpus::Turns`); an offer
that cannot shorten its vectors answers at its native width, and the row stores
whatever width came back. Cairn's gateway ignores widths, so today every turn
vector is 1536 wide. A 100k-turn workspace is still small enough that ranking
is an exhaustive scan with no vector index.

The scan reads one space only: the model and width of the selected offer.
Two models' vectors are not comparable even at one width, so after the
`embeddingModel` setting changes the lane answers from fewer vectors while the
sweep refills it, never from a mix (see `docs/embeddings.md`).

### The vectors are resident, and a query never loads them

A query scans every turn in its space, so something of each has to be in memory,
and loading it is seconds of work at 2,048 wide (the baseline of 2026-12-11
timed in-query loads of 0.5 to 6.3 s). So one `TurnIndex` per space
(`cairn_embeddings::turn_index`), covering every project, is loaded in the
background once the startup space reconcile has run, and kept current by a
keeper (`SemanticSearch::spawn_keeper`): every 30 s it appends the rows stored
above the highest rowid it holds, and about every ten minutes it checks
membership, dropping rows that left `turn_embeddings` (the table is tiered, so
rows go with their execution) and taking rows that appeared below that rowid.
Dead rows are compacted away once they pass an eighth of the index. A change of space or of its generation reloads it
whole, after dropping the old copy, so two are never resident.

What stays in memory is a packed code of each vector (`turn_code`), its rowid and
its project: 272 bytes a turn at 2,048 wide, where the vector is 8,192. The code
keeps one bit per dimension from 1,536 wide, two from 512 and four below that,
because a narrower vector has fewer dimensions to average the rounding over. A
query is rounded to four bits per dimension, so an estimate of the cosine is a
few ANDs and popcounts. Estimates only choose a shortlist, eight times the depth
asked for and between 400 and 1,600 turns; those vectors are read from
`turn_embeddings` by rowid and ranked by exact cosine, so the order and the
scores are exact and a turn deleted since the last refresh is not returned. The
scan and that read share what is left of the 400 ms deadline, or 150 ms when
less is left, and past it the search declines as slow.

On the live corpus of 2026-12-28 (170,138 turns at 2,048 wide, 218 real
queries) the shortlist held every one of the exact top 10 and 99.8% of the top
100. `bench/search-latency/turn-index.ts` exports the vectors to repeat that
measurement with `measure_recall_latency_and_memory`.

The index has a budget of 256 MiB (`INDEX_BUDGET`) for every chunk alive at
once. A sixteenth of it, and one chunk, is left for the copies a refresh makes,
so the index holds up to about 923,000 turns at 2,048 wide. When more are stored it holds the newest by `turns.created_at`, down to
fifteen sixteenths of that so that new turns do not trim it on every
refresh; the older ones are found by their words alone. Age is never read from
the rowid, because a change of model embeds history newest first. A refresh
chooses its rows before reading any vector: arrivals older than the oldest turn
kept by the last trim are passed over even when there is room, and arrivals that
would not fit bring on a membership check at once. Compaction rebuilds the index
a sixteenth of the budget at a time and publishes each run. Before every run,
append and reload, the refresh waits for the searches still scanning a replaced
snapshot to finish, so replaced chunks never add up. A search takes its
snapshot for the scan alone, a few milliseconds, never across the query embed or
the database read.

The codes live in fixed-size chunks, and each snapshot shares every chunk it did not
change: a refresh copies at most the last, partly filled chunk, and a query
reads whatever snapshot is published without waiting on the keeper. Before
the first load finishes the lane declines as warming.

A separate 256-entry cache holds query vectors, not ranked results. The lane
checks embedding health and a compatible published snapshot with vectors in
scope before consulting the cache. Entries are keyed by selection generation,
vector space, and exact query text. On a miss, the lane caches a successful
query embedding only after checking its model and width against the snapshot
and guarding the selection generation. Ranking still uses the current snapshot.

### One sweep serves both live and historical

Because there is one construction there is one code path. A sweep pass takes
turns that have ENDED and carry no vector, and embeds them. Live and history
differ only in where a pass looks, and both look through cursors over `turns`
in arrival (rowid) order, recorded in `embedding_state`:

- the **forward walk** reads the turns that arrived since its head, so a turn
  becomes searchable within a loop of ending;
- the **backward walk** starts where the forward walk began and reads history
  newest-first, once per embedding space, then stops;
- a turn either walk passes before it can be settled (still running, or its
  call or write failed) joins the **open set**, which the forward walk re-reads
  every pass until the turn settles.

Rowids are not visible in order. `turns` writes run as concurrent MVCC
transactions, which take a rowid at insert and become visible at commit, so a
turn can appear below one that is already visible. The forward head therefore
never moves over a turn created within the last minute: those are re-read
every pass until every turn allocated before them has committed. A new walk's
head is placed by the same rule, and a pass that finds the newest rowid below
the head (the newest turns were deleted, and after a restart their rowids are
handed out again) lowers it.

The open set rotates: a turn re-read and kept goes to the back, so a pass's
revisit cap (256) never starves the turns behind the ones that never settle.
A turn still running a day after it started is treated as orphaned (a crash
mid-turn leaves its row `running` and nothing ends it) and leaves the set, as
does a turn that consent no longer covers, since regaining consent restarts
the backward walk.

So every turn behind a cursor is settled, outside the consent scope, or open,
and a pass reads at most one window of rows (1,024) plus the open set. Its cost
follows the work it finds, never the size of history: a caught-up pass reads
nothing. That needs no instrumentation of the turn state machine's many
terminal transitions, which is why the open set is filled by the walk rather
than by the code that ends a turn. A switch of embedding model clears the
cursors in the same transaction that purges the old vectors, and an epoch in
the same row discards the cursor write of a pass that was in flight across it.
The epoch does not fence that pass's vectors: one it writes under the old model
is harmless because a turn counts as settled only by a vector of the active
model, so the restarted walk embeds over it.

The design replaced a re-derived pending set: an anti-join of every turn
against `turn_embeddings` on each pass, floored for the live path at the
newest settled `created_at`. The floor itself was a scan of every turn (about
0.4 s per minute at 180k turns, held for 7 to 8 s under contention in
production), and a turn that outlived a newer one fell below it. A wider
reconcile pass every 30 minutes had to find those, and when it found a full
page it dropped the loop into 2-second passes that each re-scanned all of
history (about 2.8 s each).

A turn still `pending` or `running` is skipped because it can still gain events.
Archived events reconstruct before their text is read, the same as they do
before indexing.

The sweep runs as a sibling task of the embed worker rather than another arm of
its loop: a first backfill walks tens of thousands of turns, and the worker owes
each incoming event its color and position fold promptly.

#### Two scopes, because uploading history is not the same act

The sweep distinguishes turns this install **watched happen** from **history
that predates the feature**, and the two need different permission.

Persisting a vector for a live turn changes what is *kept*, not what is *sent*:
the embed worker already puts every live event's text through the same gateway
on every install, which is how vibe colors work when logged out. So live turns
embed wherever a gateway token exists, which is everywhere — every install
registers an anonymous device token.

Walking back through pre-existing transcripts is the genuinely new act: a bulk
upload of prose that has never left the machine, irreversible once sent. That
scope requires **consent**: a connected account, or an embedding model the
operator chose explicitly (`Orchestrator::history_consented`), not merely a
usable token. An install that did neither gets full-text search plus semantic
coverage of every turn it watched happen — nothing predating it is uploaded. This is also the
reversible direction: the check can be removed later, but an upload cannot be
undone.

Consent and correctness are separate questions, and one flag cannot carry both.
A turn can miss the pass that reaches it: it was still running at the time, it
could not be read, or its write failed. In Cairn that is ordinary rather than
exotic, since a node's long turn is routinely outlived by the shorter sub-agent
turns it spawned. The walks keep such a turn in the open set (or, unreadable,
behind a deferral marker), and recovering it is not a history upload, so it
runs without an account. Without consent both walks pass over turns created
before **this install's participation boundary**, recorded once in
`embedding_state`; gaining consent restarts the backward walk so it reaches
them. Gating recovery on the account check instead would strand turns forever
on exactly the installs the consent split protects, and would bias the corpus
against long turns, the substantial ones a semantic search most wants to find.

On an install without consent, the pre-boundary turns therefore stay without a
vector indefinitely. That is the consent gate working, not a backlog: the sweep
idles beside them.

#### Tombstones mean one thing

A turn that carried no prose is recorded with `dims = 0` — a tombstone saying
"swept, nothing here" — so it is not reconsidered forever. Because nothing ever
clears a tombstone, it must never stand in for uncertainty. Two other outcomes
are therefore distinct:

- A **failed read** aborts the pass. Every turn in it stays pending, rather
  than a transient error writing a page of tombstones that would silently
  remove that history from the corpus for good.
- A **failed embedding call** stops the pass where it is. Each call's vectors
  are written before the next call is sent, so a failure costs one call (at
  most 16 turns), never the pass, and the turns not reached stay pending. The
  sweep then waits until the shared embedding gate opens again (see
  `docs/embeddings.md`), and while the gate is closed it loads no pages at all.
- An **archived event whose stored form would not decode** yields no text,
  which reads the same as having none. That turn is marked `dims = -1` —
  unsettled, not answered — and retried on the slow cadence once its blobs may
  have arrived. The sweep tells this apart from a genuine absence by the
  outcome `reconstruct_events_reporting` names for each event, not by whether
  the event was archived: the archived shapes a content event takes (`zstd`,
  and a `gitcoord` write) keep their prose in the compressed remainder, so only
  `Undecodable` leaves the question open. A turn of cleanly restored tool calls
  has no prose and is tombstoned; a write `Degraded` by an unresolvable commit
  lost only its regenerated diff, never its prose.

The deferral has to be a *row*, not a counter. The walks move past every turn
they read, so an unreadable turn left unmarked would be lost behind the cursor,
and held in the open set it would be re-read every loop although its blobs
arrive, if ever, on the timescale of archival restores. The marker hands it to
the slow retry instead. Both markers are excluded from retrieval by `dims > 0`.

The marker is written once, when a turn is first found unreadable. The retry
walks deferred turns in turn-id order from a cursor the sweep holds in memory,
starting over when a page comes back short, so a retry that still cannot read a
turn writes nothing. A turn that has become readable is embedded over its
marker, and one that is now certainly empty becomes a tombstone. (An earlier
version rotated by rewriting every still-unreadable marker on each pass, which
showed up in usage data as a re-embed of old turns that embedded nothing.) The
retry pages through `idx_turn_embeddings_deferred`, a partial index holding only
the markers, so a page costs its own rows.

### The lane cannot judge its own relevance

A dense retriever always returns nearest neighbors, and the geometry of
"nearest" looks the same whether or not the query has a real answer. Both
obvious guards were measured against this workspace's real history, and both
failed:

| Guard | Why it fails |
|---|---|
| Absolute similarity floor | A nonsense query's best hit scored 0.308 while genuine matches for a real query scored as low as 0.287. Cosine magnitude tracks the query's own shape, so scores compare within a query and not across queries. |
| Prominence above the corpus | Normalizing to a z-score fares no better: `asdfjkl qwertyuiop` peaked at +4.75 standard deviations, above most genuine matches for a real query. The distributions are the same shape. |

So there is no threshold to tune, and the judgment moves to where the evidence
exists. **The semantic lane runs only when the text index found something.**
With scored disjunction any single token suffices, so a natural-language
question about work that happened matches *something*, while a nonsense string
or an identifier that appears nowhere matches nothing. Silence is then the
honest answer, and it is the answer search already gave. It is also free: no
query is embedded and no gateway call is made.

## Fusion: the text ranking, with the semantic lane's places folded in

A blended read (`&semantic`) ranks text exactly as a plain read does
(`resource::lexical`, coverage first), and the semantic lane's turns become
places through the same span merge, each holding the query words its excerpt
holds. So what is fused is two ranked lists of **places**, and with nothing
from the semantic lane a blended read is the plain read, rule line included. A
semantic hit resolves to its turn's most substantial content event, which gives
it the event id, excerpt, and coordinates a text hit carries.

The lanes score in incommensurable units (word coverage and a Tantivy score
against a cosine), so every rule works from coverage and positions. Two spans
are the same place when they sit in the same job and their turn ranges touch
within the gap that built them; the lanes merge different hits, so their spans
overlap rather than coincide. A place found by both keeps the text lane's row,
because its excerpt is the passage that literally matched. Ties fall to the
better single position, then the text lane, then the newer place and the
address, so one corpus and one query always give one order. A result's `rank`
is therefore an order and never a threshold: it is the text lane's score when
only that lane answers and the fused reciprocal-rank score when both do, so its
magnitude depends on which lanes answered.

The rule is chosen by measurement, not assumed (`resource::Fusion`; the
evaluation scores each against the text ranking alone on both case sets):

- **Coverage first** (the rule blended reads use now): places holding every
  counted word keep the text ranking's order at the top; everything else is
  ordered by reciprocal rank, `1/(60 + position)` from each lane that found it.
- **Coverage tiers**: most words first, reciprocal rank within a tier. A place
  holding none of the words sits below every place holding one, so a
  meaning-only match can never reach the top: a comparison point only.
- **Reciprocal rank** over both lanes, nothing else.

The lanes are weighted **equally**, which is what reciprocal-rank fusion is for:
you do not know in advance which retriever is right, so you reward agreement
instead of picking a favorite. Down-weighting the semantic lane was tried and
measured, and it buried genuinely on-topic hits beneath text hits that had
matched only the stopwords "the" and "thing" — which scored disjunction lets
through by design.

### Degrading to text alone

The semantic lane is additive and never required. One deadline bounds it,
`SEMANTIC_DEADLINE` (400 ms, above the query embed's measured p99 of 341 ms),
counted from the moment the search starts. The lane starts before the text
lane, so its query embeds while the text index answers. It embeds once, with no
retry and no wait for a model to load (`Embed::embed_query`), and a repeated
query reuses its remembered vector. When the text index finds nothing the lane
is abandoned: that is the relevance guard above, silence rather than a
decline.

When the lane gives nothing, the text lane's result is returned as a plain
read gives it, and a note after the places says it is text only and why:

```
12. cairn://p/cairn/8840  Retention pass duration regressed · 2026-11-30 09:12 PST
   … the pass took 41 s on the large database …

Ranked: all of retention, pass first.
Lexical only: the query did not embed within 400 ms.
```

The reasons are `Decline` in `embeddings::turns`: unconfigured, paused until a
time, slow past the deadline, the model not loaded, the vectors still loading
(warming), no vectors in scope, no positively similar turn, a filter the lane
cannot express, or failed. The read's `search_reads` row keeps it as
`decline`.

### Measuring latency by phase

Every ranked read of a search resource writes one `search_reads` row
(`search::reads`), the same row that keeps the search (see "Kept searches"),
so its timings and its identity cannot disagree: its scope kind, whether it was
lexical or blended, the milliseconds of each phase it reached (the caller's
file scope as `scope_ms`, the text lane, the section after the records as
`section_ms`, the wait before the query embed, the embed, the resident vectors,
the scan, resolving hits, fusion, and the total), whether its vector read was cold,
whether a background embedding request was in flight when the query was sent,
the lane's decline if any, and how many places it ranked. A phase the read
never reached is NULL. Phases overlap, so they do not add up to the total: the
section is found beside the text lane, and the items of one `search` call run
their index passes at the same time, on blocking threads. A call resolves its
file scope (the run's branch, the files it changed and the credential paths)
once, for the first item that can return files; an item whose `kind` leaves
files out never asks for it. Beside the timings it keeps the run and job, the scope's
project and address, the query (scrubbed of registered secrets) and its
lowercased, whitespace-collapsed key, the filters, how many results it kept,
and for a blended read the query embedding with its model and width. Its
`caller` is an opaque handle on the reading run (a truncated SHA-256 of the run
id), which a bench filters its own rows by. The id is minted in memory before
the reply renders, out of blocks of 256 reserved first in
`search_id_watermark`, so an address once published is never minted again,
not after a restart, a failed write, or retention emptying the table. A search
never waits on a database write: blocks are reserved by a background task, at
boot and again when 64 ids are left, and a search that finds no reserved id
free (the write path stalled) answers unkept, without an address. The record's
write is spawned off the read's path too: a failed write costs a log line,
never a search, and a later read of that id says it was not kept. Both tables are install-local
telemetry, never exported or indexed, and evicted after 30 days, results in
pages before their search row.

`bench/search-latency/run.ts` reads the evaluation set through the running app
at each query's own scope and at workspace scope, lexical and blended, warm and
after the vector cache has lapsed. It runs from an agent shell and reads one at
a time, so its rows are exactly those under its own caller, in order; a count
or shape that does not line up fails the run rather than being guessed at. It
prints p50 and p90 per phase, split by whether each blended read's vectors were
cold, warm, or never read, and fails when a scope has no cold or warm blended
sample.

## Addressing a result

A result's URI is the whole point, so the coordinates are resolved rather than
guessed:

- Node segments come from `jobs.uri_segment` (`builder`), never the display
  `jobs.node_name` (`Builder`). The URI grammar and the app's routes both address
  the segment.
- A sub-agent hit is addressed through its **parent** node plus its own task
  segment: `.../{node}/task/{task}/chat/turn/{n}`.
- A thread's work has no issue and no execution; it is addressed by the thread's
  name at the zero node coordinate: `cairn://p/CAIRN/general/chat/turn/3`.
- The turn is the job-wide number the transcript prints (`chat/turn/N` in
  `uri-scheme.md`), from `address_lookup::jobs_turn_numbers` at index and read
  time alike. A hit with no turn links the conversation URI.

A job-wide number counts the turns of every earlier session, so a stored one goes
stale when a session gains or loses a turn after a later session has begun. The
`turns_renumber_search_*` triggers on `turns` queue that job as a `job_turns` outbox
entry, and the drain renumbers it: it maps the job's hot and archived events to
their turns and rewrites `turn` and the URI tail of the rows whose number moved.
Only the metadata file changes, since the text index stores no turn. Until that
drain, those rows hold the earlier number. When a history pack cannot be read, the
turns in the other packs are still renumbered, and the entry stays pending and is
retried an hour later; the drain and the backfills pass over it until then. The `job-turn-numbers-v1` backfill
queues the same work for every job with more than one session, 200 job rowids at
a time, because one job can mean reading many history packs.

Those coordinates are resolved in bulk rather than per row. A page of hits costs
a fixed number of queries — one per kind of referent (project keys, issue
number and title, job navigation, event locations, turn coordinates) — each a
single `WHERE id IN (…)` keyed by the ids that page collected. An id with no row
is simply absent from the resulting map, so a hit whose referent has since been
deleted loses that context instead of failing the search.

## Filters

`kind`, `role` (`assistant`/`user`/`tool` for events, `user`/`agent` for
comments, `agent`/`operator`/`system` for messages), `issue`, `thread`, `since`,
`until`, and `in=title` all push down into the Tantivy query as zero-score
clauses, so filtering never perturbs ranking. `kind=message&role=agent,operator`
is not a filter the grammar takes (a role is one value); to leave machine
notices out, filter `role=agent` or `role=operator`. `thread` takes everything
under one thread: its own chat and the documents of its issues and their
sub-issues. Library definitions are restricted the same way to the one scope
the search covers (its project, or the workspace's empty scope).

## Verified operator words

Read `cairn:@/search?sql=SELECT d.uri, h.snippet FROM hits('example words', 'authored=operator') h JOIN documents d USING (key) ORDER BY h.rank LIMIT 20`,
then open a row's chat link to see its exchange. This lexical filter matches and excerpts the
operator's independently stored prose and composer-attested annotation comments
at a verified delivery. It excludes quoted selections, attachment framing,
other items in an attention wake, and machine notices. A historical delivery
can verify separately stored prose, but flattened annotations do not verify
comments or quotes.

If nothing matches, try `search` with `{"query":"example words","kind":"chat_turn"}` for
transcript context. `role=user` describes the transcript role, not who authored
those bytes. Authored search stays local and cannot be combined with
`in=title`. The snippet is the authored excerpt;
`documents.body` remains the ordinary transcript body.

## Navigation metadata and live agents

Navigation discovery is separate from conversation retrieval. The runner read
`search_navigation_metadata({query, limit?})` returns issue and thread
destinations from the database. It has no
status or recent-issue cutoff. It matches titles, thread stable names, issue
numbers (including `#number`), and partial canonical paths. Existing Tantivy
title search supplies forgiving issue-title candidates; authoritative SQL adds
identifiers and thread metadata without another full-text engine. A thread's
canonical name is also its display label; its retired prose-title column is
not restored or searched. The response
is bounded to 100 rows (50 by default); the query is limited to 512 bytes.
Exact identifiers/names rank before prefixes and substrings, with update recency
and project/resource identity breaking ties. SQL substring matching scans
metadata, not transcript bodies; bounded output is not a constant-work guarantee.

Each metadata row includes `projectId`, `projectKey`, and canonical `uri`.
Per-lane failures are exposed through `get_navigation_availability`, so partial
results are not presented as a complete empty answer.

`get_live_agent_census({})` returns compact individual working agents, not owner
rollups or transcripts. After one compact project-authority lookup,
one batched census statement starts from nonterminal jobs with active heads,
open prompts or pending permissions, then walks only those candidates toward
their addressable ancestors. It includes old executions, thread sessions and
recursive task descendants without expanding every historical job. Terminal
jobs are excluded even when stale turns, prompts or permissions remain. It
shares the node-status head-turn fallback and activity mapping: a pending/running
head turn is running; an unanswered, unwithdrawn current prompt or pending
permission is awaiting input. A blocked artifact gate alone is idle. Cards carry job/session identity,
owner coordinates and exact URI; jobs with no addressable issue/thread home
are omitted. Deterministic source/project/URI/job ordering does not prioritize
waiting agents. Clients preserve their opening order while updating entries.

The app's `search_content` command retrieves against authorized project sets
before Tantivy's result limit, then enriches hits against the database.

`resolve_navigation_passage({uri, projectId?})` resolves supported canonical
node/task/thread `chat/turn/N` and `chat/run/event` addresses to an event ID
without loading event bodies. Turn selection is shared with resource reads:
node and task turn numbers are job-wide across sessions. Run/event addresses retain their
exact run ordinal and stored event sequence. Missing coordinates return null;
unsupported addresses and ambiguous project keys return an explanation.
Supplying `projectId` disambiguates matching project keys.
Workflow jobs remain addressable roots even when they have a delegation parent;
their tasks use the same root predicate as node resolution and census.
Content hits already carry the representative event ID and need no resolution.

### Carrier authority and measurement

These reads are registered only on the runner-user invoke surface, shared by
HTTP `/api/invoke` and `/ws`. They inherit that carrier's existing authentication:
configured servers require a runner-user JWT; no-JWT developer/desktop runners
deliberately admit ordinary loopback work without resource-scoped filtering.
An invoke argument such as `projectId` is not a grant. The run-bearer MCP surface
and grant-scoped resource reads do not expose these commands; no metadata or
census resource URI was added. This distinction must remain explicit if either
read is later exposed to a grant-scoped carrier.

The metadata read's plan is not pinned and is a scan by design: it walks each
authorized project's issues and threads through their project indexes and
matches substrings row by row, so its cost grows with the workspace's issue and
thread counts. The census's cost is bounded by the live set instead of by
history. It finds its candidates through partial indexes holding only live
rows: `idx_turns_live` (turns pending or running) and `idx_prompts_open`
(prompts neither answered nor withdrawn), plus `idx_permission_requests_status`
for pending permissions. It then seeks each candidate's job and ancestors by
primary key. The census spells each predicate exactly as its index does,
because Turso substitutes a partial index only when the query's terms imply
it; `jobs::queries::tests::the_census_seeks_only_the_live_set` pins the plan.
At about 238k turns with 20 live, the statement took 26 ms against the old full
scans and under 1 ms with the indexes. Index ingestion as
well as retrieval is scope-aware on the runner-wide path, so a retained private
copy's outbox cannot replace or delete its owning team's indexed documents.

Post comments retain their comment ID as the hit identity, while bulk enrichment
resolves their parent post so both post and comment hits navigate to the exact
`cairn://posts/<post-id>` destination, including workspace-global posts.

A message hit addresses the message itself, `cairn://p/P/messages/N` (its
`messages.number`), placed in the project its URI read accepts: a channel
message's channel's project, a direct's first recipient's. Project-channel
message hits open the project's merged conversation around
the addressed message (`NavigationContentDetail`); it is not a browsable tab.
Its canonical query includes those messages alongside thread prose and
thread-touching messages, scoped to the requested project. The project-message
branch uses the channel index and applies the same timestamp/ID cursor before
its own limit; blank messages are excluded before counting the page. Home entry
IDs retain message IDs, so a search passage can be located without a new payload
shape or a separate message-only timeline.
