//! Task resource contracts.
//!
//! Verbatim `ResourceContract` table entries, assembled into
//! `RESOURCE_CONTRACTS` by the module facade in table order.

use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const TASK_TERMINAL_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskTerminal,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/terminal/{slug}",
        name: "Task terminal",
        description: "Sub-agent task terminal output scoped to the task job. delete is two-stage: it stops a running terminal (output and exit status stay readable), and removes an exited one, freeing its slug.",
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
                example: "write({changes:[{target:\"cairn:~/terminal/SLUG\",mode:\"create\",payload:{command:\"...\",wake:\"exit\"}}]})",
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

pub(crate) const TASK_BROWSER_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskBrowser,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/browser/{slug}",
        name: "Task browser",
        description: "Sub-agent task shared browser pane (native webview) scoped to the task job. replace = go to a URL (sets the page; url required). create = open/ensure the pane (url optional). patch = drive it: navigate (url/navigate) or history/interaction (action: back|forward|reload|click|type|select|drag|scroll|waitFor|waitForNavigation|waitForLoad|clearData; click/type/select/scroll take a selector, visible text, or a ?interactive handle, and drag adds a toSelector/toText/toHandle destination). delete = close it. create/replace/patch are an idempotent ensure — they reuse the open pane (reopening it if closed) and never error on an existing slug. Read returns the live url/title/status plus current page content (paged via ?offset/?limit); ?screenshot for a native PNG, ?console/?network for captured runtime buffers, ?interactive for actionable elements as durable handles (e1..eN). Add ?return_content=true to a write to get the post-action page inline. Self-heals across an app restart.",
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

pub(crate) const TASK_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::Task,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{name}",
    name: "Task summary",
    description: "Sub-agent task job summary with status and metadata. An append of content sends the task a direct message, delivered exactly as an append to its /messages is. A patch with action:stop ends the task for its spawner: a call waiting on it returns at once saying it was stopped, with what it had produced. A patch with executor sets the task's own placement default (a task never inherits its parent's); executor:null clears it. A patch carries action or executor, never both.",
    read_projections: NO_PROJECTIONS,
    related: TASK_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[
        MutationSpec {
            authority: Authority::Anyone,
            label: "send direct message",
            example: "write({changes:[{target:\"cairn:~/task/NAME\",mode:\"append\",payload:{content:\"...\"}}]})",
            ..MESSAGE_APPEND
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[TASK_ACTION],
            optional: &[TASK_STOP_REASON],
            authority: Authority::Anyone,
            label: "stop a task you spawned",
            example: "write({changes:[{target:\"cairn:~/task/NAME\",mode:\"patch\",payload:{action:\"stop\",reason:\"finishing this myself\"}}]})",
        },
        MutationSpec {
            mode: ChangeMode::Patch,
            required: &[PLACEMENT_DEFAULT_EXECUTOR],
            optional: &[],
            authority: Authority::Anyone,
            label: "set or clear the task's placement default",
            example: "write({changes:[{target:\"cairn:~\",mode:\"patch\",payload:{executor:{name:\"bbs\"}}}]})",
        },
    ],
};

pub(crate) const TASK_MESSAGES_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskMessages,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{name}/messages",
        name: "Task messages",
        description: "Direct messages to and from a sub-agent task. The task analogue of node /messages: append delivers a direct message, read returns the task's direct-message stream, newest `limit` by default, or from the oldest with `offset`.",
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
        related: TASK_MESSAGES_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            authority: Authority::Anyone,
            label: "send direct message",
            example: "write({changes:[{target:\"cairn://p/PROJECT/NUMBER/EXEC/NODE/task/NAME/messages\",mode:\"append\",payload:{content:\"...\",cc:[\"cairn://p/PROJECT/NUMBER/EXEC/NODE\"]}}]})",
            ..MESSAGE_APPEND
        }],
    };

pub(crate) const TASK_CHAT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskChat,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{name}/chat",
    name: "Task transcript",
    description: "Turn-structured digest of the sub-task conversation",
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
            kind: ResourceKind::TaskChatTurn,
            actions: false,
        },
        RelatedSpec {
            label: "raw stream",
            kind: ResourceKind::TaskChatRaw,
            actions: false,
        },
    ],
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const TASK_CHAT_RAW_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskChatRaw,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{name}/chat/raw",
    name: "Raw task transcript",
    description:
        "Full unsummarized sub-task transcript stream; the digest's programmatic and grep fallback",
    read_projections: &[ProjectionSpec {
        key: "format",
        values: "json (JSONL with one reconstructed event per line; Markdown by default)",
    }],
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const TASK_CHAT_TURN_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskChatTurn,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{name}/chat/turn/{turn}",
    name: "Task transcript turn",
    description: "Turn-scoped task transcript slice",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const TASK_CHAT_EVENT_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskChatEvent,
    uri_template:
        "cairn://p/{project}/{number}/{exec}/{node}/task/{name}/chat/{run_seq}/{event_seq}",
    name: "Task transcript event",
    description: "Single event from a task transcript",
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

pub(crate) const TASK_ARTIFACT_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskArtifact,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/{name}",
        name: "Task artifact",
        description: "Sub-task output artifact. Write it via change to cairn:~/<name>; the payload is validated against the task's declared schema. Patch accepts either artifact-field merge payloads (for example {content}) or text replacement operations ({old_string,new_string,field?}); text replacement helper keys are operations and are not stored as artifact metadata.",
        read_projections: &[ProjectionSpec {
            key: "format",
            values: "json (exact stored artifact data; absent = Markdown)",
        }],
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Create,
                required: &[],
                optional: &[TITLE, CONTENT],
                authority: Authority::Anyone,
                label: "write artifact",
                example: "write({changes:[{target:\"cairn:~/result\",mode:\"create\",payload:{content:\"...\"}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: &[CONTENT, OLD_STRING, NEW_STRING, FIELD, REPLACE_ALL],
                authority: Authority::Anyone,
                label: "edit artifact",
                example: "field merge: write({changes:[{target:\"cairn:~/result\",mode:\"patch\",payload:{content:\"...\"}}]}) | text replacement: write({changes:[{target:\"cairn:~/result\",mode:\"patch\",payload:{old_string:\"old\",new_string:\"new\",field:\"content\"}}]})",
            },
        ],
    };

pub(crate) const TASK_BROWSER_NETWORK_REQUEST_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskBrowserNetworkRequest,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/browser/{slug}/network/{request_id}",
    name: "Task browser network request",
    description: "Sanitized detail for one stable task-browser network capture handle. Request and response bodies are bounded, binary and cross-origin bodies are explicitly omitted, and portable redirect data is aggregate-only. Handles survive navigation but expire on browser close, runner restart, or bounded archive eviction.",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[],
};
