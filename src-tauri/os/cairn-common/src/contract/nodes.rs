use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const NODE_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::Node,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}",
        name: "Node summary",
        description: "Execution node summary with status and metadata. An append of content sends the node a direct message, delivered exactly as an append to its /messages is. A patch with action:stop interrupts a running node's active turn and parks its session warm (resumable, not a kill). A patch with action:defer and until holds the reminders a node idle without handoff raises to its parent and the operator (tenet 1548). A patch with executor sets the node's placement default, which its own run batches, terminals and REPLs inherit when a call names no executor (executor:null clears it); a patch carries action or executor, never both. A `pr` action node also reads back its live GitHub state and accepts merge, merge_when_ready, cancel_merge, close, refresh and publish actions on this bare URI.",
        read_projections: &[ProjectionSpec {
            key: "diff",
            values: "full (inline the live PR patch text on a pr action node)",
        }],
        related: NODE_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                authority: Authority::Anyone,
                label: "send direct message",
                example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/EXEC/NODE\",mode:\"append\",payload:{content:\"...\"}}]})",
                ..MESSAGE_APPEND
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[NODE_ACTION],
                optional: &[
                    PR_METHOD,
                    PR_PRECONDITION,
                    PR_CANCEL_REASON,
                    NODE_DEFER_UNTIL,
                ],
                authority: Authority::Anyone,
                label: "stop a running node, defer its idle reminders, or act on a pr action node",
                example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/EXEC/NODE\",mode:\"patch\",payload:{action:\"stop\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[PLACEMENT_DEFAULT_EXECUTOR],
                optional: &[],
                authority: Authority::Anyone,
                label: "set or clear the node's placement default",
                example: "write({changes:[{target:\"cairn:~\",mode:\"patch\",payload:{executor:{os:\"linux\"}}}]})",
            },
        ],
    };

pub(crate) const NODE_MESSAGES_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeMessages,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/messages",
        name: "Node messages",
        description: "Direct messages to and from a node agent. Canonical messaging target for a node, symmetric with project/issue /messages: append delivers a direct message (queued and steered if the recipient is mid-turn), to this node and any `cc` recipients as one stored message; read returns the node's direct-message stream across all of its runs, each line marked with its delivery urgency, its recipients when there are several, and its citable URI: the newest `limit` messages by default (the page says where they sit in the whole stream), reading forward from `since`, or from the oldest with `offset`.",
        read_projections: &[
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
                values: "N messages skipped, oldest first; -N reads the last N (a page's footer names the next page)",
            },
            ProjectionSpec {
                key: "limit",
                values: "N (at most 200)",
            },
        ],
        related: NODE_MESSAGES_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            authority: Authority::Anyone,
            label: "send direct message",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/EXEC/NODE/messages\",mode:\"append\",payload:{content:\"...\",cc:[\"cairn://p/PROJECT/t/THREAD\"]}}]})",
            ..MESSAGE_APPEND
        }],
    };

pub(crate) const NODE_PROGRESS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeProgress,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/progress",
        name: "Workflow progress",
        description: "Durable phase/log progress timeline for a workflow node. Append records a typed entry -- a `phase` boundary (text = phase name) or a `log` line (text = message); read returns the chronological timeline with timestamps. The harness phase()/log() verbs write here and the workflow monitoring panel renders it.",
        read_projections: &[
            ProjectionSpec {
                key: "since",
                values: "EPOCH",
            },
            ProjectionSpec {
                key: "limit",
                values: "N",
            },
        ],
        related: NODE_PROGRESS_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Append,
            required: &[PROGRESS_KIND, PROGRESS_TEXT],
            optional: &[],
            authority: Authority::Anyone,
            label: "append a phase or log entry",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/EXEC/NODE/progress\",mode:\"append\",payload:{kind:\"phase\",text:\"scope\"}}]})",
        }],
    };

pub(crate) const NODE_CHAT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeChat,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/chat",
    name: "Node transcript",
    description: "Turn-structured digest of the agent conversation",
    read_projections: &[
        ProjectionSpec {
            key: "since",
            values: "epoch seconds, YYYY-MM-DD (a local day) or RFC 3339 (inclusive; keeps turns that started then or later, before grep, offset and limit)",
        },
        ProjectionSpec {
            key: "until",
            values: "epoch seconds, YYYY-MM-DD (a local day) or RFC 3339 (inclusive; keeps turns that started then or earlier)",
        },
        ProjectionSpec {
            key: "latest",
            values: "true|false (newest turn first; events within a turn stay chronological)",
        },
        ProjectionSpec {
            key: "messages",
            values: "full (render user & assistant messages unabridged instead of truncated)",
        },
        ProjectionSpec {
            key: "diffs",
            values: "true (inline each file write's change body beneath its row)",
        },
    ],
    related: &[
        RelatedSpec {
            label: "full turn",
            kind: ResourceKind::NodeChatTurn,
            actions: false,
        },
        RelatedSpec {
            label: "raw stream",
            kind: ResourceKind::NodeChatRaw,
            actions: false,
        },
    ],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_CHAT_RAW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeChatRaw,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/chat/raw",
    name: "Raw transcript",
    description: "Full unsummarized transcript stream; the digest's programmatic and grep fallback",
    read_projections: &[ProjectionSpec {
        key: "format",
        values: "json (JSONL with one reconstructed event per line; Markdown by default)",
    }],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_CHAT_TURN_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeChatTurn,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/chat/turn/{turn}",
    name: "Transcript turn",
    description: "Turn-scoped transcript slice",
    read_projections: &[
        ProjectionSpec {
            key: "messages",
            values: "full (messages are already unabridged)",
        },
        ProjectionSpec {
            key: "latest",
            values: "true|false (a single turn has no turn order to change)",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_CHAT_EVENT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeChatEvent,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/chat/{run_seq}/{event_seq}",
    name: "Transcript event",
    description: "Single event from a node transcript",
    read_projections: &[
        ProjectionSpec {
            key: "call",
            values: "N (one-based tool call for write mode=apply; omit on read)",
        },
        ProjectionSpec {
            key: "offset",
            values: "N",
        },
        ProjectionSpec {
            key: "limit",
            values: "N",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub const ARTIFACT_PATCH_LABEL: &str = "edit, confirm, or defer this artifact";

pub(crate) const NODE_ARTIFACT_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeArtifact,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/{name}",
        name: "Node artifact",
        description: "Agent output artifact (plan, PR, etc.). Write it via change to cairn:~/<name>; the payload is validated against the node's declared schema. Patch accepts either artifact-field merge payloads (for example {content}) or text replacement operations ({old_string,new_string,field?}); text replacement helper keys are operations and are not stored as artifact metadata. A PR artifact reads back its live GitHub state and accepts merge, merge_when_ready, cancel_merge, close, refresh, and publish actions; close also resolves the issue as closed and retires its branch (its open-PR actions block says how to recover the commits).",
        read_projections: &[
            ProjectionSpec { key: "format", values: "json (stored artifact data plus armed merge state when present; absent = Markdown)" },
            ProjectionSpec { key: "diff", values: "full (Markdown-only; inline the live PR patch text on a PR artifact)" },
        ],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[],
                optional: &[TITLE, CONTENT],
                authority: Authority::Anyone,
                label: "write artifact",
                example: "write({changes:[{target:\"cairn:~/plan\",mode:\"create\",payload:{title:\"...\",content:\"...\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    CONTENT,
                    OLD_STRING,
                    NEW_STRING,
                    FIELD,
                    REPLACE_ALL,
                    CONFIRMED,
                    CONFIRM_VERSION,
                    DEFER,
                    PR_ARTIFACT_ACTION,
                    PR_METHOD,
                    PR_PRECONDITION,
                    PR_CANCEL_REASON,
                ],
                authority: Authority::Anyone,
                label: ARTIFACT_PATCH_LABEL,
                example: "field merge: write({changes:[{target:\"cairn:~/plan\",mode:\"patch\",payload:{content:\"...\"}}]}) | text replacement: write({changes:[{target:\"cairn:~/plan\",mode:\"patch\",payload:{old_string:\"old\",new_string:\"new\",field:\"content\"}}]}) | confirm a gated artifact: write({changes:[{target:\"cairn:~/plan\",mode:\"patch\",payload:{confirmed:true}}]}) | defer a gated artifact: write({changes:[{target:\"cairn://p/PROJECT/N/1/planner/plan\",mode:\"patch\",payload:{defer:{until:[{fact:\"issue_resolution\",issue:\"cairn://p/PROJECT/M\",resolution:\"merged\"}]}}}]})",
            },
        ],
    };

pub(crate) const NODE_DIFF_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeDiff,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/diff",
    name: "Node workspace diff",
    description: "Layered view of a node's jj workspace change against its resolved base, including revisions, changed files, commits, patch, structural outlines, and validation without requiring git or jj knowledge; a delegated task's home-relative diff projects to its owning node",
    read_projections: &[
        ProjectionSpec {
            key: "view",
            values: "commits|patch|symbols|check (absent = summary)",
        },
        ProjectionSpec {
            key: "file",
            values: "PATH (implies view=patch when view is absent)",
        },
        ProjectionSpec {
            key: "glob",
            values: "PATTERN (scope changed files for summary/symbols or patch sections)",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_UPSTREAM_SYNC_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeUpstreamSync,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/upstream-sync",
    name: "Upstream sync",
    description: "The open upstream sync episode for this issue branch, its current merge coordinate, and the paths and inputs that need a decision. Only the managed branch owner can read or patch it.",
    read_projections: &[ProjectionSpec {
        key: "format",
        values: "json (unformatted status)",
    }],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[KeySpec::new(
            "coordinate",
            KeyType::Object,
            "Copy episodeId, issueHead, forkTip and upstreamTip from the read; these identify the snapshot, not selectable parents",
        )],
        optional: &[
            KeySpec::new(
                "resolutions",
                KeyType::Object,
                "Conflict path to decision: {kind:'text',content,executable?}, {kind:'delete'} or {kind:'issueHead'}",
            ),
            KeySpec::new(
                "edits",
                KeyType::Object,
                "Non-conflicting path to {decision,reason}; {kind:'automatic'} restores the automatic merge entry. Omission reuses a decision only if its inputs match",
            ),
        ],
        authority: Authority::Anyone,
        label: "apply upstream sync decisions",
        example: r#"write({changes:[{target:"cairn:~/upstream-sync",mode:"patch",payload:{coordinate:{episodeId:"<episodeId>",issueHead:"<issueHead>",forkTip:"<forkTip>",upstreamTip:"<upstreamTip>"},resolutions:{"src/example.rs":{kind:"issueHead"}}}}]})"#,
    }],
};

pub(crate) const NODE_REBASE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeRebase,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/rebase",
    name: "Node rebase",
    description: "The active conflict resolution session for this node's branch: what advanced the base, the three-way coordinates, the incoming file list flagged conflicting or clean-on-retry, whether markers are in the checkout, the sanctioned next action, and any acceptance the branch still owes. view=base-ours is what your branch did, view=base-theirs what arrived. A patch moves this branch's ancestry on request. Design: docs/jj-store.md.",
    read_projections: &[
        ProjectionSpec {
            key: "view",
            values: "merged|base-ours|base-theirs (absent = session summary)",
        },
        ProjectionSpec {
            key: "file",
            values: "PATH (scope a patch view to one file)",
        },
        ProjectionSpec {
            key: "offset",
            values: "N (first patch line to render)",
        },
        ProjectionSpec {
            key: "limit",
            values: "N (patch lines to render; capped by the server)",
        },
    ],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[REBASE_ACTION],
        optional: &[
            REBASE_FINGERPRINT,
            REBASE_RESOLUTION,
            REBASE_CANCEL_HOLDING_BATCH,
            REBASE_WITHDRAW_INTEGRATION,
            REBASE_DROP_INCOMING_REASON,
            REBASE_FAST_FORWARD_BRANCH,
            REBASE_CATCH_UP_MODE,
            REBASE_REVIEW_PATHS,
            REBASE_REVIEWED_THROUGH,
            REBASE_THROUGH,
            REBASE_ACCEPTANCE_ID,
            REBASE_EXPECTED_HEAD,
            REBASE_DISMISS_REASON,
            REBASE_SOURCE_COMMIT,
            REBASE_SOURCE_BASE,
            REBASE_SOURCE_BASE_REASON,
            REBASE_EXPECTED_TIP,
        ],
        label: "replay this branch, take origin's fast-forward of it or its base, merge origin's diverged copy into it, retry its recovery repair, rerun its regeneration, rebuild it from attested coordinates, set its catch-up mode, mark its review, or dismiss an unknown acceptance",
        authority: Authority::OperatorApproval {
            when: "; catch-up-mode",
            after: "",
        },
        example: "replay: write({changes:[{target:\"cairn:~/rebase\",mode:\"patch\",payload:{action:\"replay\",resolution:\"take-committed-tip\"}}]}) | dismiss an unknown acceptance: write({changes:[{target:\"cairn:~/rebase\",mode:\"patch\",payload:{action:\"dismiss-acceptance\",acceptance_id:\"ID\",expected_head:\"FULL_HEAD\",reason:\"...\"}}]}) | rebuild a flagged branch: write({changes:[{target:\"cairn:~/rebase\",mode:\"patch\",payload:{action:\"rebuild\",source_commit:\"FULL_SOURCE\",source_base:\"FULL_CUT\",source_base_reason:\"...\",expected_tip:\"FULL_FLAGGED_TIP\"}}]})",
    }],
};

pub(crate) const NODE_TERMINAL_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeTerminal,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/terminal/{slug}",
        name: "Node terminal",
        description: "Execution node terminal output. delete is two-stage: it stops a running terminal (output and exit status stay readable), and removes an exited one, freeing its slug.",
        read_projections: TERMINAL_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[COMMAND],
                optional: &[DESCRIPTION, WAKE, RESIDENT_EXECUTOR, TERMINAL_RESTART],
                authority: Authority::Anyone,
                label: "start terminal",
                example: "write({changes:[{target:\"cairn:~/terminal/SLUG\",mode:\"create\",payload:{command:\"...\",wake:\"ready\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Append,
                required: &[CONTENT],
                optional: &[SUBMIT],
                authority: Authority::Anyone,
                label: "send to terminal",
                example: "write({changes:[{target:\"cairn:~/terminal/SLUG\",mode:\"append\",payload:{content:\"rs\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                authority: Authority::Anyone,
                label: "stop terminal (again to remove it)",
                example: "write({changes:[{target:\"cairn:~/terminal/SLUG\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const NODE_REPL_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeRepl,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/repl/{slug}",
        name: "Node REPL",
        description: "A stateful interpreter session that keeps variables, imports, and definitions alive across run calls. create spawns the eval-server (interpreter python or typescript, required only for a NEW slug; python-only deps preloads packages via uv — use it instead of pip install inside the session). Send code by adding the `repl` key to a run item — run({commands:[{code:\"x+1\",interpreter:\"python\",repl:\"SLUG\"}]}) — NOT a resource append. Read returns the status banner plus the live namespace (name/type/value per binding; python-only). The REPL itself is durable: its transcript, language, and deps survive the interpreter, so a dead session reads as exited with its fate rather than missing. create on an exited slug RESUMES it — the generation increments, interpreter/deps are inherited, the transcript continues, but THE NAMESPACE STARTS EMPTY. delete is two-stage: it stops a running interpreter (transcript kept), and discards the REPL when called again. Node-scoped; no interpreter survives a host restart.",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[],
                optional: &[REPL_INTERPRETER, REPL_DEPS, RESIDENT_EXECUTOR],
                authority: Authority::Anyone,
                label: "start or resume REPL",
                example: "write({changes:[{target:\"cairn:~/repl/SLUG\",mode:\"create\",payload:{interpreter:\"python\",deps:[\"pandas\"]}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                authority: Authority::Anyone,
                label: "stop REPL (again to discard it)",
                example: "write({changes:[{target:\"cairn:~/repl/SLUG\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const NODE_BROWSER_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeBrowser,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/browser/{slug}",
        name: "Node browser",
        description: "Execution node shared browser pane (native webview). cairn:~/browser is the default shared session (slug optional; add /SLUG for additional browsers). replace = go to a URL (sets the page; url required). create = open/ensure the pane (url optional). patch = drive it: navigate (url/navigate) or history/interaction (action: back|forward|reload|click|type|select|drag|scroll|waitFor|waitForNavigation|waitForLoad|clearData; click/type/select/scroll take a selector, visible text, or a ?interactive handle, and drag adds a toSelector/toText/toHandle destination). delete = close it. create/replace/patch are an idempotent ensure — they reuse the open pane (reopening it if closed) and never error on an existing slug. Read returns the live url/title/status plus current page content (paged via ?offset/?limit); ?screenshot for a native PNG, ?console/?network for captured runtime buffers, ?interactive for actionable elements as durable handles (e1..eN). Add ?return_content=true to a write to get the post-action page inline. The user sees and can drive the same session, which self-heals across an app restart.",
        read_projections: BROWSER_READ_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[],
                optional: &[BROWSER_URL],
                authority: Authority::Anyone,
                label: "open/ensure browser",
                example: "write({changes:[{target:\"cairn:~/browser\",mode:\"create\",payload:{url:\"https://example.com\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Replace,
                required: &[BROWSER_URL],
                optional: &[],
                authority: Authority::Anyone,
                label: "go to a URL (set the page)",
                example: "write({changes:[{target:\"cairn:~/browser\",mode:\"replace\",payload:{url:\"https://example.com\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[
                    BROWSER_URL,
                    BROWSER_ACTION,
                    BROWSER_SELECTOR,
                    BROWSER_TEXT,
                    BROWSER_HANDLE,
                    BROWSER_VALUE,
                    BROWSER_SUBMIT,
                    BROWSER_TO_SELECTOR,
                    BROWSER_TO_TEXT,
                    BROWSER_TO_HANDLE,
                    BROWSER_MODE,
                    BROWSER_STEPS,
                    BROWSER_DELAY_MS,
                    BROWSER_TO,
                    BROWSER_BY,
                    BROWSER_TIMEOUT_MS,
                    BROWSER_KINDS,
                ],
                authority: Authority::Anyone,
                label: "navigate / drive browser",
                example: "write({changes:[{target:\"cairn:~/browser\",mode:\"patch\",payload:{action:\"click\",text:\"Sign in\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[],
                optional: &[],
                authority: Authority::Anyone,
                label: "close browser",
                example: "write({changes:[{target:\"cairn:~/browser\",mode:\"delete\"}]})",
            },
        ],
    };

pub(crate) const NODE_BROWSER_NETWORK_REQUEST_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeBrowserNetworkRequest,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/browser/{slug}/network/{request_id}",
    name: "Node browser network request",
    description: "Sanitized detail for one stable browser network capture handle. Request and response bodies are bounded, binary and cross-origin bodies are explicitly omitted, and portable redirect data is aggregate-only. Handles survive navigation but expire on browser close, runner restart, or bounded archive eviction.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[],
};
