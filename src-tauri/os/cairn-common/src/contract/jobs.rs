use super::specs::*;
use super::types::*;
use cairn_uri::ResourceKind;

pub(crate) const JOB_TODOS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::JobTodos,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/todos",
        name: "Node todos",
        description: "Todo list owned by a node job (read, replace/append/patch via change)",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Replace,
                required: &[TODOS],
                optional: &[],
                authority: Authority::Anyone,
                label: "replace todos",
                example: "write({changes:[{target:\"cairn:~/todos\",mode:\"replace\",payload:{todos:[{content:\"...\",status:\"pending\"}]}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Append,
                required: &[TODOS],
                optional: &[],
                authority: Authority::Anyone,
                label: "append todos",
                example: "write({changes:[{target:\"cairn:~/todos\",mode:\"append\",payload:{todos:[{content:\"...\",status:\"pending\"}]}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[UPDATES],
                optional: &[],
                authority: Authority::Anyone,
                label: "patch todos",
                example: "write({changes:[{target:\"cairn:~/todos\",mode:\"patch\",payload:{updates:[{id:\"...\",status:\"completed\"}]}}]})",
            },
        ],
    };

const FILE_CHECK_REQUEST: MutationSpec = MutationSpec {
    mode: ChangeMode::Append,
    required: &[],
    optional: &[
        KeySpec::new("suite", KeyType::Str, "one configured suite"),
        KeySpec::new("suites", KeyType::Array(&KeyType::Str), "several configured suites, one request each"),
        KeySpec::new(
            "revision",
            KeyType::Str,
            "a branch name, commit id or node URI; omitted: this node's own head (required from a thread, which has none). A managed branch or node behind its base is judged carried onto it, which moves that branch's head and tells its owner; a commit id is judged exactly as that commit and never moves a branch",
        ),
        KeySpec::new(
            "executor",
            KeyType::Object,
            "{name} for one machine or {os} for a platform; a string naming exactly one of them (\"linux\", \"bginf-studio\") means that object. Explicit pins outside the suite's verdictPlatforms are refused at filing",
        ),
        KeySpec::new(
            "selectorSource",
            KeyType::Str,
            "explicit (default) | inherited: who chose executor",
        ),
        KeySpec::new(
            "retry",
            KeyType::Bool,
            "run afresh even when a reusable verdict is recorded",
        ),
        KeySpec::new(
            "selection",
            KeyType::Str,
            "related (default) | full: on a branch revision the default runs the change's related selection, as its review lane does; full runs the whole suite. A revision its target already contains (main's) always runs the whole suite",
        ),
    ],
    authority: Authority::Anyone,
    label: "file a check request (only the check is placed; missing verdicts on handed-off heads wait with branch review, while exploratory requests wait last and may take an hour or more; end your turn and its outcome wakes you when it settles, or stay in the turn with run waitFor on the request URI it returns)",
    example: "write({changes:[{target:\"cairn:~/checks\",mode:\"append\",payload:{suite:\"rust-lint\",revision:\"main\"}}]})",
};

pub(crate) const NODE_CHECKS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeChecks,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/checks",
        name: "Node checks",
        description: "Project check results for a node job — running: live log tail; done: cached pass/fail verdicts — and the check requests it filed (Requested). Append files a check request, which waits behind every other kind of work and under load can wait an hour or more. Its outcome wakes the filer when it settles, so ending the turn needs no call; to stay in the turn instead, wait for one with run waitFor kind:\"checks\" ref:<request URI>, or for all of this node's open requests with ref:\"cairn:~/checks/requests\" on:\"settled\". Wait for the node's lanes with run waitFor kind:\"checks\" ref:<this URI> on:\"settled\": any node's at any time, your own while a check wave is in flight",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[FILE_CHECK_REQUEST],
    };

pub(crate) const NODE_CHECK_REQUESTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeCheckRequests,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/checks/requests",
    name: "Node open check requests",
    description: "The check requests this node filed that are still open: suite, revision, where each stands, how long since it was filed, and a link to each request. Exactly the set run waitFor kind:\"checks\" ref:\"cairn:~/checks/requests\" on:\"settled\" waits on",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const TASK_CHECK_REQUESTS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskCheckRequests,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/checks/requests",
    name: "Task open check requests",
    description: "The check requests this sub-agent task filed that are still open, with a link to each. Exactly the set a settled checks wait on this address waits on",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_BATCHES_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeBatches,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/batches",
    name: "Node batches",
    description: "Run batches owned by this node only (not its tasks): those still in flight (suspended with their call or detached from it), then those that kept running after their call answered with a handle, newest first: state, verdict, and what each committed. Each is listed by its call address, `calls/<n>`, where it is cancelled",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_BATCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeBatch,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/batches/{n}",
    name: "Node batch",
    description: "The address a run had before it was addressed by its call, `calls/<n>`, which this page names. It reads one run batch of this node, by the number the batch took within the node's job, and its whole lifecycle: in flight (suspended with its call or detached from it) or settled: where it stands now and the item it is running, its verdict and output once settled, and whether it committed. Wait for it to settle with run waitFor kind:\"batch\" ref:<this URI>, which resumes with its result. Any thread on the install (its sessions and their tasks), the owner, a node sharing its branch, or the operator may patch action:cancel to stop this batch only, with an optional reason. The owner's resumed result and batch page name the cancelling principal and reason; a commit already being written stands",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[BATCH_ACTION],
        optional: &[BATCH_CANCEL_REASON],
        authority: Authority::Anyone,
        label: "cancel this run batch",
        example: "write({changes:[{target:\"cairn:~/batches/3\",mode:\"patch\",payload:{action:\"cancel\"}}]})",
    }],
};

const SENT_CALL: &[ProjectionSpec] = &[ProjectionSpec {
    key: "sent",
    values: "<id>: the one call its client sent with this id, which a lost write's answer prints, instead of the list. It names the call's own `calls/{n}`. An unknown id means the effect is unknown, never that the write did not apply",
}];

const CANCEL_RUN: &[MutationSpec] = &[MutationSpec {
    mode: ChangeMode::Patch,
    required: &[BATCH_ACTION],
    optional: &[BATCH_CANCEL_REASON],
    authority: Authority::Anyone,
    label: "cancel this call's run",
    example: "write({changes:[{target:\"cairn:~/calls/12\",mode:\"patch\",payload:{action:\"cancel\"}}]})",
}];

pub(crate) const NODE_CALLS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeCalls,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/calls",
    name: "Node calls",
    description: "The `read`, `search`, `write` and `run` calls this node made (not those of its tasks), running ones first, then newest first: number, verb, status and what each asked for. One-shot agent calls are spawned at cairn:~/agent-calls",
    read_projections: SENT_CALL,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const NODE_CALL_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeCall,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/calls/{n}",
    name: "Node call",
    description: "One recorded `read`, `search`, `write` or `run` call of this node, by the number it took within the node's job: its verb, status, payload, what each item did and the call it replayed. A `run` also shows where it stands now, its live progress, output and commit; wait for it with run waitFor kind:\"batch\" ref:<this URI>. A `write` also shows its recorded outcome. Any thread on the install (its sessions and their tasks), the owner, a node sharing its branch, or the operator may patch action:cancel to stop a run; a commit already being written stands. Send a call again with the same verb and `from`: `write({from:\"cairn:~/calls/12\", patch:[{old_string, new_string}]})`; `drop` and `only` pick its items. A `run`, or a call with an item that did not succeed, is kept 14 days, any other 2",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: CANCEL_RUN,
};

pub(crate) const NODE_WRITE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeWrite,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/writes/{id}",
    name: "Node write outcome",
    description: "The recorded outcome of one `write` call of this job whose answer may not have reached it: each item's state (applied, running, not started, not applied, unconfirmed, or failed), the commit it made, and its final report once it settles. This is the older address of `cairn:~/calls?sent=<id>`, and it names the call's own `calls/<n>`. Readable by whoever may read this job's transcript. A missing record means no outcome was recorded and the effect is unknown, never that the write did not apply",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const TASK_CHECKS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskChecks,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/checks",
    name: "Task checks",
    description: "Project check results for a sub-agent task job, and the check requests it filed. Append files a check request",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[FILE_CHECK_REQUEST],
};

pub(crate) const NODE_WAKES_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeWakes,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/wakes",
        name: "Node wakes",
        description: "Wake subscriptions owned by a node job (read; subscribe/mute/unmute/unsubscribe via write)",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Append,
                required: &[],
                optional: &[KeySpec::new("subscribe", KeyType::Object, "source filter; kind:\"terminal\" resumes the node on exit by default; with on:\"output\" and phrase, each distinct phrase is its own one-shot (match or exit), kind:\"checks\" when a node's project check lanes settle (ref defaults to your own node) or, with ref:<check request URI>, when that request settles (its filer is woken without subscribing), kind:\"issue\" with ref:<issue URI> watches that issue (an active subscription wakes on resolution when factKinds is omitted or includes \"resolved\"; the reply reports an already-resolved status), kind:\"requests\" with ref:\"cairn://requests/N\" for one wake naming only the run request and outcome (fires at once if it already settled), kind:\"posts\" for new posts your home may see (no ref), or {subscribe:{kind:\"post\",ref:\"cairn://posts/1\"}} for future comments on one visible post, kind:\"rebuild\" with contains:<commit on main: full id, a prefix such as the 12-character id Cairn prints, a branch or a node URI; stored as the full id | issue URI> once when the runner boots with a build whose source commit contains it (fires at once if the current boot already does); phrase and on apply only to terminal watches (kind:\"process\" with a terminal ref and a phrase is read as terminal output), and a key a kind does not use is refused"), KeySpec::new("schedule", KeyType::Object, "thread-only recurrence {every, reason} or one-shot {starts:\"live\", contains:<rebuild target>, in:\"15m\", reason}; live waits for a stamped production boot containing the target, then counts from that boot's recorded time without resetting on restarts. Live requires in from \"0s\" through \"180d\" and rejects at or every. Closing the target issue unmerged cancels the wake and notifies its filer"), KeySpec::new("condition", KeyType::Object, "thread-only standing SQL predicate over cairn:~/db (sql, reason, optional once); evaluated after every committed write and fires when it starts returning rows"), KeySpec::new("measure", KeyType::Object, "thread-only one-shot measurement for a question that is not a single number (when a capability's effect is one number, file a success criterion on its issue instead: success:[{metric, comparison, threshold, within}]): {in:\"14d\" | at:RFC3339, sql, source:\"cairn://db\" (default) | \"cairn:@/search\", reason, issue?}; also accepts the schedule live timing keys (starts:\"live\", in, contains), with issue as the boot target when contains is omitted. When both are supplied, contains selects the boot target and issue still controls deferred SQL validation and the result comment; the SQL is validated when filed (a query naming a table or column added by an open issue's branch or an undeployed merge is accepted pending; validation runs at the first boot containing the merge. If the issue closes unmerged, the measure is cancelled and its filer notified), run at the due time as your own read, and delivered to you with its rows or error (and as a comment on issue), e.g. {measure:{in:\"14d\",sql:\"SELECT count(*) FROM tool_invocations WHERE ts > unixepoch('now','-14 days')\",source:\"cairn://db\",reason:\"adoption after cairn/8244\",issue:\"cairn://p/cairn/8244\"}}; cancel with delete {unsubscribe:{kind:\"measure\",ref:ID}}"), KeySpec::new("mute", KeyType::Object, "source filter"), KeySpec::new("until", KeyType::Object, "source filter that lifts the mute")],
                authority: Authority::Anyone,
                label: "subscribe, schedule, arm a condition, schedule a measurement, or mute wakes",
                example: "write({changes:[{target:\"cairn:~/wakes\",mode:\"append\",payload:{subscribe:{kind:\"terminal\",ref:\"cairn:~/terminal/<slug>\",on:\"exit\"}}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[KeySpec::new("unmute", KeyType::Object, "source filter")],
                optional: &[],
                authority: Authority::Anyone,
                label: "unmute wakes",
                example: "write({changes:[{target:\"cairn:~/wakes\",mode:\"patch\",payload:{unmute:{kind:\"issue\",ref:\"cairn://p/CAIRN/1\"}}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Delete,
                required: &[KeySpec::new("unsubscribe", KeyType::Object, "source filter; kind:\"requests\" with ref:\"cairn://requests/N\" cancels that request watch; a terminal ref removes all its watches unless phrase selects one output watch")],
                optional: &[],
                authority: Authority::Anyone,
                label: "unsubscribe wakes",
                example: "write({changes:[{target:\"cairn:~/wakes\",mode:\"delete\",payload:{unsubscribe:{kind:\"issue\",ref:\"cairn://p/CAIRN/1\"}}}]})",
            },
        ],
    };

pub(crate) const NODE_TASKS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeTasks,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/tasks",
        name: "Node tasks",
        description: "Delegated sub-agent tasks owned by a node job, or by a sub-agent task at .../task/{task}/tasks (read; spawn via change append; stop one you spawned with a patch {action:\"stop\"} on its own task address)",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: &[CrossActionSpec {
            kind: ResourceKind::Task,
            mode: ChangeMode::Patch,
            label: "stop a task you spawned (on its task address)",
            presentation: None,
        }],
        mutations: &[MutationSpec {
            mode: ChangeMode::Append,
            required: &[SUBAGENT_TYPE, TASK_DESCRIPTION],
            optional: &[
                KeySpec::new("prompt", KeyType::Str, ""),
                KeySpec::new(
                    "models",
                    KeyType::Array(&KeyType::Str),
                    "the allotment the task selects its model within, replacing its agent's: pool ids and provider/model pairs, e.g. [lg] or [claude/opus]; defaults to the agent's",
                ),
                KeySpec::new(
                    "skills",
                    KeyType::Array(&KeyType::Str),
                    "self-spawn only; use bare skill names; omit for task defaults, [] for no skills, or list a complete replacement to freeze at append",
                ),
                KeySpec::new(
                    "session",
                    KeyType::Str,
                    "new (fresh context) | fork (copy parent's); default new",
                ),
                KeySpec::with_aliases(
                    "background",
                    &["runInBackground"],
                    KeyType::Bool,
                    "fire-and-forget; returns task URIs without waiting",
                ),
            ],
            authority: Authority::Anyone,
            label: "spawn task",
            example: "write({changes:[{target:\"cairn:~/tasks\",mode:\"append\",payload:{subagentType:\"Explore\",description:\"map parser flow\",prompt:\"...\"}}]})",
        }],
    };

pub(crate) const NODE_AGENT_CALLS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::NodeAgentCalls,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/agent-calls",
    name: "Node agent calls",
    description:
        "Ephemeral agent calls owned by a node job — one prompt in, schema-validated JSON out (read; spawn via change append)",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Append,
        required: &[KeySpec::new("prompt", KeyType::Str, "the call's instruction")],
        optional: &[
            KeySpec::new(
                "subagentType",
                KeyType::Str,
                "worker agent name; defaults to Explore",
            ),
            KeySpec::new(
                "outputSchema",
                KeyType::Str,
                "preset name or inline JSON Schema; defaults to the return contract",
            ),
            KeySpec::new(
                "branch",
                KeyType::Str,
                "inherit (default; the caller's branch) | none (no repository access)",
            ),
            KeySpec::new(
                "models",
                KeyType::Array(&KeyType::Str),
                "the allotment the call selects its model within, replacing its agent's: pool ids and provider/model pairs, e.g. [sm] or [claude/haiku]; defaults to the agent's",
            ),
            KeySpec::new("label", KeyType::Str, "durable workflow tag"),
            KeySpec::new("phase", KeyType::Str, "durable workflow phase tag"),
            KeySpec::with_aliases(
                "background",
                &["runInBackground"],
                KeyType::Bool,
                "fire-and-forget; returns call URIs without waiting",
            ),
            KeySpec::new("description", KeyType::Str, "display title; defaults to the label or prompt"),
            KeySpec::new("taskIndex", KeyType::Int, "workflow call index"),
            KeySpec::new("ordinal", KeyType::Int, "workflow dispatch ordinal; replay reuses the journaled call"),
        ],
        authority: Authority::Anyone,
        label: "spawn call",
        example: "write({changes:[{target:\"cairn:~/agent-calls\",mode:\"append\",payload:{prompt:\"Summarize X as JSON\",outputSchema:\"return\"}}]})",
    }],
};

const QUESTIONS_PROJECTIONS: &[ProjectionSpec] = &[ProjectionSpec {
    key: "state",
    values: "open | lapsed | answered | handled | moot | withdrawn: only questions in that state",
}];

const ASK_QUESTION: MutationSpec = MutationSpec {
            mode: ChangeMode::Append,
            required: &[QUESTIONS],
            optional: &[
                KeySpec::new(
                    "blocking",
                    KeyType::Bool,
                    "default true; false records the question and returns its URI at once, and you keep working: the answer reaches you when it is given, at your next tool call or by resuming you if your turn has ended (it also stays readable at the URI, and ?wait blocks on it)",
                ),
                KeySpec::new(
                    "background",
                    KeyType::Bool,
                    "blocking's negation, as a tasks append spells it: background:true is blocking:false",
                ),
                KeySpec::new(
                    "ordinal",
                    KeyType::Int,
                    "a workflow's dispatch ordinal for a non-blocking ask (implies blocking:false); a replay at the same ordinal returns the same question",
                ),
                KeySpec::new(
                    "context",
                    KeyType::Str,
                    "what the question is about, in your own words, with the canonical URIs it concerns (aim under 2000 characters); shown collapsed beneath the question, so nobody has to re-explain it",
                ),
                KeySpec::new(
                    "moot_when",
                    KeyType::Array(&KeyType::Object),
                    "gate clauses in the after: vocabulary (AND), criterion included; when all come true the question closes itself as moot and you are told, e.g. [{fact:\"pr_state\",issue:\"cairn://p/PROJECT/N\",state:\"merged\"}]",
                ),
                KeySpec::new(
                    "source",
                    KeyType::Str,
                    "a parent thread forwarding a child thread's question to the operator: that question's canonical URI. Refused while another forward of it is open. An answer here reaches you and leaves the child's question open for you to answer in your own words; if the child's question is answered directly first, this one closes as moot and you are told",
                ),
            ],
            authority: Authority::Anyone,
            label: "ask question",
            example: "write({changes:[{target:\"cairn:~/questions\",mode:\"append\",payload:{questions:[{question:\"...\",options:[{label:\"...\",description:\"...\"}],multiSelect:false}]}}]})",
        };

const ANSWER_QUESTION_KEYS: &[KeySpec] = &[
    ANSWER,
    ANSWERS,
    QUESTION_HANDLED,
    QUESTION_MOOT,
    QUESTION_NOTE,
    QUESTION_WITHDRAW,
];
const ANSWER_QUESTION_COMPAT_KEYS: &[KeySpec] = &[ANSWER, ANSWERS, QUESTION_NOTE];
const ANSWER_QUESTION_LABEL: &str = "answer question";
const ANSWER_QUESTION_COMPAT_LABEL: &str = "answer question (compat)";
const QUESTION_DESCRIPTION: &str = "A single question: its state, context, moot_when, and how it was resolved. The asker may withdraw its own; anyone answering may give an answer, handled:true or moot:true";

pub(crate) const NODE_QUESTIONS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeQuestions,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/questions",
        name: "Node questions",
        description: "Questions asked by a node, newest first, with state (open, lapsed, answered, handled, moot, withdrawn), age, and the condition that closes each (read; ask via change append)",
        read_projections: QUESTIONS_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[ASK_QUESTION],
    };

pub(crate) const NODE_QUESTION_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodeQuestion,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/questions/{segment}",
        name: "Node question",
        description: QUESTION_DESCRIPTION,
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: ANSWER_QUESTION_KEYS,
                authority: Authority::Anyone,
                label: ANSWER_QUESTION_LABEL,
                example: "write({changes:[{target:\"cairn://p/PROJ/1/1/planner/questions/q-1\",mode:\"patch\",payload:{answers:[{index:0,selection:\"Option A\"},{index:1,text:\"free-form answer\"}]}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Append,
                required: &[],
                optional: ANSWER_QUESTION_COMPAT_KEYS,
                authority: Authority::Anyone,
                label: ANSWER_QUESTION_COMPAT_LABEL,
                example: "write({changes:[{target:\"cairn://p/PROJ/1/1/planner/questions/q-1\",mode:\"append\",payload:{answer:\"Option 1\"}}]})",
            },
        ],
    };

pub(crate) const THREAD_QUESTIONS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::ThreadQuestions,
        uri_template: "cairn://p/{project}/t/{name}/questions",
        name: "Thread questions",
        description: "Questions asked by this thread's session, newest first, with state (open, lapsed, answered, handled, moot, withdrawn), age, and the condition that closes each (read; ask via change append). {name} is the thread's path: a child thread's is parent/child. A top-level thread's questions are asked of the operator; a child thread's are asked of its parent thread (tenet 1510), which answers them or forwards one to the operator with `source`",
        read_projections: QUESTIONS_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[ASK_QUESTION],
    };

pub(crate) const THREAD_QUESTION_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::ThreadQuestion,
        uri_template: "cairn://p/{project}/t/{name}/questions/{segment}",
        name: "Thread question",
        description: QUESTION_DESCRIPTION,
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[
            MutationSpec {
                mode: ChangeMode::Patch,
                required: &[],
                optional: ANSWER_QUESTION_KEYS,
                authority: Authority::Anyone,
                label: ANSWER_QUESTION_LABEL,
                example: "write({changes:[{target:\"cairn://p/PROJ/t/topic/latency/questions/q-1\",mode:\"patch\",payload:{answers:[{index:0,selection:\"Option A\"},{index:1,text:\"free-form answer\"}]}}]})",
            },
            MutationSpec {
                mode: ChangeMode::Append,
                required: &[],
                optional: ANSWER_QUESTION_COMPAT_KEYS,
                authority: Authority::Anyone,
                label: ANSWER_QUESTION_COMPAT_LABEL,
                example: "write({changes:[{target:\"cairn://p/PROJ/t/topic/latency/questions/q-1\",mode:\"append\",payload:{answer:\"Option 1\"}}]})",
            },
        ],
    };

pub(crate) const NODE_PERMISSIONS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodePermissions,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/permissions",
        name: "Node permissions",
        description: "Permission requests raised by a node job: pending worktree-fence crossings and tool prompts plus their resolutions (read; answer one via its segment)",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const NODE_PERMISSION_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::NodePermission,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/permissions/{segment}",
        name: "Node permission",
        description: "A single permission request and its resolution; patch {decision, scope} to answer when authorized; some requests only the operator may allow",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[
                PERMISSION_DECISION,
                PERMISSION_SCOPE,
                PERMISSION_LIFETIME,
                PERMISSION_EXPIRES_IN_SECONDS,
                PERMISSION_MESSAGE,
            ],
            authority: Authority::Anyone,
            label: "answer permission",
            example: "write({changes:[{target:\"cairn://p/PROJ/1/1/builder/permissions/perm-1\",mode:\"patch\",payload:{decision:\"deny\",message:\"write it under $TMPDIR instead\"}}]})",
        }],
    };

pub(crate) const TASK_QUESTIONS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskQuestions,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/questions",
        name: "Task questions",
        description: "Questions asked by a sub-agent task job, newest first, with state (open, lapsed, answered, handled, moot, withdrawn), age, and the condition that closes each (read; ask via change append)",
        read_projections: NODE_QUESTIONS_CONTRACT.read_projections,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NODE_QUESTIONS_CONTRACT.mutations,
    };

pub(crate) const TASK_QUESTION_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskQuestion,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/questions/{segment}",
        name: "Task question",
        description: "A single question asked by a sub-agent task job: its state, context, moot_when, and how it was resolved. The asking task may withdraw it; anyone answering may give an answer, handled:true or moot:true",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NODE_QUESTION_CONTRACT.mutations,
    };

pub(crate) const TASK_PERMISSIONS_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskPermissions,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/permissions",
        name: "Task permissions",
        description: "Permission requests raised by a sub-agent task job: pending worktree-fence crossings and tool prompts plus their resolutions (read; answer one via its segment)",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: NO_MUTATIONS,
    };

pub(crate) const TASK_PERMISSION_CONTRACT: ResourceContract =
    ResourceContract {
        kind: ResourceKind::TaskPermission,
        uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/permissions/{segment}",
        name: "Task permission",
        description: "A single permission request raised by a sub-agent task job and its resolution; patch {decision, scope} to answer when authorized; some requests only the operator may allow",
        read_projections: NO_PROJECTIONS,
        related: NO_RELATED,
        cross_actions: NO_CROSS_ACTIONS,
        mutations: &[MutationSpec {
            mode: ChangeMode::Patch,
            required: &[],
            optional: &[
                PERMISSION_DECISION,
                PERMISSION_SCOPE,
                PERMISSION_LIFETIME,
                PERMISSION_EXPIRES_IN_SECONDS,
                PERMISSION_MESSAGE,
            ],
            authority: Authority::Anyone,
            label: "answer permission",
            example: "write({changes:[{target:\"cairn://p/PROJ/1/1/builder/task/review/permissions/perm-1\",mode:\"patch\",payload:{decision:\"deny\",message:\"write it under $TMPDIR instead\"}}]})",
        }],
    };

pub(crate) const TASK_BATCHES_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskBatches,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/batches",
    name: "Task batches",
    description: "Run batches owned by this task only: those in flight, then those that outlived their call, newest first. Each is listed by its call address, `calls/<n>`, where it is cancelled",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const TASK_BATCH_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskBatch,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/batches/{n}",
    name: "Task batch",
    description: "The address a run had before it was addressed by its call, `calls/<n>`, which this page names. It reads one run batch of this task, by the number the batch took within the task's job: in flight or settled: where it stands and the item it is running, its verdict, output and commit. Wait for it to settle with run waitFor kind:\"batch\" ref:<this URI>, which resumes with its result. Any thread on the install (its sessions and their tasks), the owner, a node sharing its branch, or the operator may patch action:cancel to stop this batch only, with an optional reason. The owner's resumed result and batch page name the cancelling principal and reason; a commit already being written stands",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: &[MutationSpec {
        mode: ChangeMode::Patch,
        required: &[BATCH_ACTION],
        optional: &[BATCH_CANCEL_REASON],
        authority: Authority::Anyone,
        label: "cancel this run batch",
        example: "write({changes:[{target:\"cairn://p/PROJ/1/1/builder/task/review/batches/3\",mode:\"patch\",payload:{action:\"cancel\"}}]})",
    }],
};

pub(crate) const TASK_CALLS_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskCalls,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/calls",
    name: "Task calls",
    description: "The `read`, `search`, `write` and `run` calls this task made (not those of its own tasks), running ones first, then newest first: number, verb, status and what each asked for. One-shot agent calls are spawned at cairn:~/agent-calls",
    read_projections: SENT_CALL,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};

pub(crate) const TASK_CALL_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskCall,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/calls/{n}",
    name: "Task call",
    description: "One recorded `read`, `search`, `write` or `run` call of this task, by the number it took within the task's job: its verb, status, payload, what each item did and the call it replayed. A `run` also shows where it stands now, its live progress, output and commit; wait for it with run waitFor kind:\"batch\" ref:<this URI>. A `write` also shows its recorded outcome. Any thread on the install (its sessions and their tasks), the owner, a node sharing its branch, or the operator may patch action:cancel to stop a run; a commit already being written stands. Send a call again with the same verb and `from`: `write({from:\"cairn:~/calls/12\", patch:[{old_string, new_string}]})`; `drop` and `only` pick its items. A `run`, or a call with an item that did not succeed, is kept 14 days, any other 2",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: CANCEL_RUN,
};

pub(crate) const TASK_WRITE_CONTRACT: ResourceContract = ResourceContract {
    kind: ResourceKind::TaskWrite,
    uri_template: "cairn://p/{project}/{number}/{exec}/{node}/task/{task}/writes/{id}",
    name: "Task write outcome",
    description: "The recorded outcome of one `write` call of this job whose answer may not have reached it: each item's state (applied, running, not started, not applied, unconfirmed, or failed), the commit it made, and its final report once it settles. This is the older address of `cairn:~/calls?sent=<id>`, and it names the call's own `calls/<n>`. Readable by whoever may read this job's transcript. A missing record means no outcome was recorded and the effect is unknown, never that the write did not apply",
    read_projections: NO_PROJECTIONS,
    related: NO_RELATED,
    cross_actions: NO_CROSS_ACTIONS,
    mutations: NO_MUTATIONS,
};
