use cairn_core_base::storage::retention::is_thread_namespace;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    Secret,
    Noise,
    Derived,
    Bookkeeping,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    Indexed {
        kind: &'static str,
    },
    Within {
        kind: &'static str,
        parent: &'static str,
    },
    Later {
        why: &'static str,
    },
    Never(Reason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds,
    Text,
    Mixed,
    Unwritten,
}

impl TimeUnit {
    pub fn label(self) -> &'static str {
        match self {
            TimeUnit::Seconds => "epoch seconds",
            TimeUnit::Milliseconds => "epoch milliseconds",
            TimeUnit::Microseconds => "epoch microseconds",
            TimeUnit::Nanoseconds => "epoch nanoseconds",
            TimeUnit::Text => "ISO-8601 text",
            TimeUnit::Mixed => "epoch seconds in some rows, epoch milliseconds in others",
            TimeUnit::Unwritten => "no unit, nothing writes it",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Table {
    pub name: &'static str,
    pub about: &'static str,
    pub time: Option<TimeUnit>,
    pub units: &'static [(&'static str, TimeUnit)],
    pub rows: Option<&'static str>,
}

const fn t(name: &'static str, about: &'static str) -> Table {
    Table {
        name,
        about,
        time: None,
        units: &[],
        rows: None,
    }
}

impl Table {
    const fn secs(self) -> Self {
        self.time(TimeUnit::Seconds)
    }

    const fn ms(self) -> Self {
        self.time(TimeUnit::Milliseconds)
    }

    const fn text(self) -> Self {
        self.time(TimeUnit::Text)
    }

    const fn time(mut self, unit: TimeUnit) -> Self {
        self.time = Some(unit);
        self
    }

    const fn units(mut self, units: &'static [(&'static str, TimeUnit)]) -> Self {
        self.units = units;
        self
    }

    const fn rows(mut self, template: &'static str) -> Self {
        self.rows = Some(template);
        self
    }

    pub fn unit_of(&self, column: &str) -> Option<TimeUnit> {
        self.units
            .iter()
            .find(|(name, _)| *name == column)
            .map(|(_, unit)| *unit)
            .or_else(|| self.time.filter(|_| is_ambiguous_time(column)))
    }
}

pub fn is_ambiguous_time(column: &str) -> bool {
    let column = column.to_ascii_lowercase();
    [
        "_at",
        "_ts",
        "_time",
        "_start",
        "_started",
        "_until",
        "_since",
        "_deadline",
        "timestamp",
    ]
    .iter()
    .any(|suffix| column.ends_with(suffix))
        || matches!(
            column.as_str(),
            "ts" | "at" | "since" | "until" | "expires" | "created" | "updated" | "deadline"
        )
}

pub fn entry(table: &str) -> Option<(&'static CatalogGroup, &'static Table)> {
    SEARCH_CATALOG.iter().find_map(|group| {
        group
            .tables
            .iter()
            .find(|entry| entry.name == table)
            .map(|entry| (group, entry))
    })
}

pub fn in_table_family(table: &str) -> bool {
    SEARCH_CATALOG
        .iter()
        .filter_map(|group| group.table_family)
        .any(|family| family(table))
}

#[derive(Debug, Clone, Copy)]
pub struct CatalogGroup {
    pub class: &'static str,
    pub coverage: Coverage,
    pub tables: &'static [Table],
    pub table_family: Option<fn(&str) -> bool>,
}

const fn indexed(
    class: &'static str,
    kind: &'static str,
    tables: &'static [Table],
) -> CatalogGroup {
    CatalogGroup {
        class,
        coverage: Coverage::Indexed { kind },
        tables,
        table_family: None,
    }
}

const fn later(class: &'static str, why: &'static str, tables: &'static [Table]) -> CatalogGroup {
    CatalogGroup {
        class,
        coverage: Coverage::Later { why },
        tables,
        table_family: None,
    }
}

const fn never(class: &'static str, reason: Reason, tables: &'static [Table]) -> CatalogGroup {
    CatalogGroup {
        class,
        coverage: Coverage::Never(reason),
        tables,
        table_family: None,
    }
}

pub const THREAD_DATABASE_ROWS: &str = "Thread database rows";

pub const SEARCH_CATALOG: &[CatalogGroup] = &[
    indexed("Issues", "issue", &[t("issues", "One row per issue, a numbered unit of work with its title, status, progress and parent links; written by the issue writers in cairn-core and cairn-attention when an issue is filed or its status changes.").secs().rows("cairn://p/PROJECT/N"), t("issue_labels", "One row per label attached to an issue, linking issue_id to label_id with the time it was attached; written by the labels attach code in cairn-core-base when a label is added to or removed from an issue.").secs(), t("labels", "One row per workspace label, a named colour tag that can be applied to issues; written by the labels crud code in cairn-core-base when a label is created, renamed or deleted, and by incident filing when it tags an issue.").secs()]),
    indexed("Issue comments", "comment", &[t("comments", "One row per comment on an issue, with a per-issue seq number, content and source; written by the issue comment code in cairn-core-base when a comment is posted, edited or deleted.").secs().rows("cairn://p/PROJECT/N/comments/SEQ")]),
    indexed("Posts and post comments", "post", &[t("posts", "One row per post in the cross-project post corpus, with its title, content and author; written by cairn-db posts storage (create_post) when an agent or operator appends a post.").secs().rows("cairn://posts/ID")]),
    indexed("Posts and post comments", "comment", &[t("post_comments", "One row per comment on a post, with its content and author, in creation order; written by cairn-db posts storage (create_post_comment) when someone comments on a post.").secs().rows("cairn://posts/ID")]),
    indexed("Tenets", "tenet", &[t("tenets", "One row per tenet, a statement a project's threads put to the operator with its verdict, status and revision; written by the tenets write path (propose, answer, withdraw, supersede) when a thread changes one.").secs().rows("cairn://p/PROJECT/tenets/N")]),
    indexed("Artifacts", "artifact", &[t("artifacts", "One row per artifact, a versioned output a job produces such as a return, review or plan, with its type and data; written by the artifact write path in cairn-core when a job or gate records or revises one.").secs()]),
    indexed("Chat transcripts", "chat_turn", &[t("events", "One row per session event streamed from a run, such as a tool call, message or usage record, with its type, token counts and cost; written by the transcript stream store as a run emits events.").secs()]),
    CatalogGroup {
        class: "Chat transcripts",
        coverage: Coverage::Within {
            kind: "chat_turn",
            parent: "events",
        },
        tables: &[t("operator_deliveries", "One row per operator message delivered into a job's turn, with its author, source payload and provider checkpoint; written by the operator delivery recorder in cairn-db and the rewind checkpoint code when a delivery happens.").secs()],
        table_family: None,
    },
    indexed("Messages", "message", &[t("messages", "One row per message posted to a thread, issue or project channel, with its sender, content and urgency; written by cairn-core-base messages and the attention push path when a message is sent or pushed to a job.").secs()]),
    CatalogGroup {
        class: "Messages",
        coverage: Coverage::Within {
            kind: "message",
            parent: "messages",
        },
        tables: &[t("message_recipients", "One row per recipient of a message, naming the job or run it is delivered to and its wake setting; written by the direct and pending-delivery message paths when a message is addressed to a job.").secs()],
        table_family: None,
    },
    CatalogGroup {
        table_family: Some(is_thread_namespace),
        ..never(
            "Thread records in the application database",
            Reason::Derived,
            &[
                t("thread_grant_writes", "One row per write a thread made through a table it was granted, with the grant, table, action and whether a row changed; nothing writes it any more, because each thread's own database records these.").text(),
                t("thread_headlines", "One row per headline a thread shows the operator, a short line with a canonical ref and an until time, at most ten live per thread; written through the thread db write path when the agent adds or retires one.").text(),
                t("thread_intent", "One row per thread, its single current intent and working notes; written through the thread db write path when the thread's agent patches its intent.").text(),
                t("thread_journal", "One row per journal entry a thread keeps (event, decision, lesson, watch, question or queue), with its note and resolution; written through the thread db write path when the agent appends or resolves an entry.").text(),
                t("thread_objects", "One row per SQL object a thread has created in its own schema, a table, index, trigger or view; written by threads/namespace allocate, rename and retire when the thread's schema changes."),
            ],
        )
    },
    later(
        "Questions to the operator and answers",
        "a `question` kind",
        &[t("prompts", "One row per question a thread or job asks the operator, with its questions, answer and any withdrawal; written by the authorization prompts code when a question is asked, answered or withdrawn.").secs()],
    ),
    later(
        "Thread eras and compaction overviews",
        "an `era` kind",
        &[t("thread_eras", "One row per era of a thread's history, a span between compactions with its summary and summary status; written by thread compaction when a history is compacted and by the era worker when a summary is generated.").secs().units(&[("summarized_at", TimeUnit::Milliseconds)]), t("thread_compaction_entries", "One row per entry of a thread's compaction generation, a summarised block of its history with its source kind, overview and turn range; written by threads/compaction.rs persist_generation when a thread is compacted.")],
    ),
    later(
        "Threads",
        "a `thread` kind for name and jurisdiction",
        &[t("threads", "One row per thread, a named durable agent home inside a project with its status, attention and parent; written when a thread is created or its status or attention changes.").secs().rows("cairn://p/PROJECT/NAME")],
    ),
    later("Buckets", "a `bucket` kind for bucket names", &[t("buckets", "One row per thread-owned bucket, a named and size-capped store of files with its retention, sensitivity and owner; written by operator_requests create_bucket when a bucket request is approved and by buckets/delete.rs when a bucket is deleted.").ms().rows("cairn://p/PROJECT/THREAD/buckets/NAME")]),
    later(
        "Operator run requests",
        "a rendering for the JSON report",
        &[t("requests", "One row per operator request, an ask a thread files for the operator to act on such as a fenced command or setting change, with its kind, state and attempt; written by cairn-db requests storage when a request is filed or recomputed.").secs(), t("request_requesters", "One row per requester on an operator request, recording who asked, from which run and why; written by cairn-db requests storage when a requester files, joins or withdraws from a request.").secs(), t("request_report_receipts", "One row per report recorded against a request attempt, with the attempt, its claim and the report JSON; written by cairn-db requests storage when a consumer or pre-dispatch report is recorded.").secs()],
    ),
    later(
        "Permission asks and decisions",
        "a design for tool-input JSON, shared with chat tool inputs",
        &[t("permission_requests", "One row per tool permission request a running agent raises for operator approval, with the tool name, input, status and response; written by the authorization permission code when a tool needs approval and when it is answered.").secs()],
    ),
    later(
        "Check observations and failures",
        "deduplication by failure signature; one row per test per run",
        &[t("check_result_observations", "One row per recorded check result, a check run at a commit with its verdict, phase timings and executor facts; written when a check run settles and its verdict is recorded.").ms().rows("cairn://p/PROJECT/check-observations/N"), t("check_test_results", "One row per test within a recorded check observation, with its status, duration and failure excerpt; written with its observation when a check run settles.")],
    ),
    later(
        "Main-incident evidence",
        "checking whether each body is already an issue comment",
        &[t("main_incident_evidence", "One row per piece of evidence from a failed main-branch check, with its fingerprint, draft and the issue it was filed to; written by execution/main_incidents_store.rs when main check failures are ingested and filed.").secs()],
    ),
    later(
        "Route decision feedback",
        "a small kind for operator notes",
        &[t("route_decision_feedback", "One row per routing decision that sent or refused a message or wake to a thread, with its outcome and any later operator label or engagement; written by cairn-db route_feedback as decisions are swept and labelled.").secs()],
    ),
    later(
        "Wake reasons",
        "a small kind; a handful of rows",
        &[t("wake_measures", "One row per one-shot measure a thread schedules, a read-only query run at its due_at with the result woken to the thread, with its state and outcome; written by orchestrator/wakes/measures.rs when created and when fired.").secs(), t("wake_schedules", "One row per recurring wake schedule a thread owns, firing every every_ms after its anchor, with its active or muted state; written by cairn-attention wakes/schedules.rs when a schedule is created, muted or fired.").secs(), t("wake_conditions", "One row per wake condition a thread owns, a read-only query checked on changes with its last outcome and fire edge; written by cairn-attention wakes/conditions.rs when a condition is created, evaluated, fired or deleted.").secs()],
    ),
    later(
        "REPL exchanges",
        "a design shared with chat tool inputs",
        &[t("repl_exchanges", "One row per send to a REPL session, with its code, status, value, output and duration; written pending by execution/repl/store.rs when a send is submitted and settled in place when it finishes.").ms()],
    ),
    later(
        "Inbound channel text",
        "a visibility rule for external channels",
        &[t("channel_inbound", "One row per inbound message from an external channel such as iMessage, with its sender, text, rejection reason and acknowledgement; written by the channel ledger when a provider message is inserted and when a reply acknowledges it.").time(TimeUnit::Mixed)],
    ),
    later(
        "Operator messages",
        "rows; the table is unused",
        &[t("operator_messages", "One row per message an agent or job sends to the operator, with its headline link and seen and answered state; written by cairn-core operator/messages.rs when a message is inserted, seen or answered.").secs()],
    ),
    later(
        "Inference draft rationale",
        "a small kind",
        &[t("inference_draft_summaries", "One row per draft revision of an inference profile generation, the snapshot the operator is shown to approve, with the agent's one-line rationale; written by orchestrator/inference_generate/summary.rs when a revision is recorded.").ms()],
    ),
    later(
        "Attachments and images",
        "captions or OCR; file names alone are thin",
        &[t("attachments", "One row per attachment, a file or image stored for an issue or thread with its media type, size and content hash and any retirement or removal; written by cairn-core-base attachments.rs when a file is stored, retired or removed.").secs(), t("image_refs", "One row per image reference on a project issue, keyed by ordinal and content hash; written by the project import in cairn-core-base projects/migrate.rs, the only writer found under src-tauri.").secs()],
    ),
    later(
        "Resource notices",
        "a small kind for authored standing notices",
        &[t("resource_notices", "One row per resource notice, a short note a project or thread leaves on a resource for readers, with its author, refs and shown count; written by cairn-core resource_notices set when a notice is posted or replaced.").secs().units(&[("expires", TimeUnit::Text)])],
    ),
    never("Tenet revisions", Reason::Derived, &[t("tenet_revisions", "One row per revision of a tenet, holding its statement, rationale, state and any operator verdict on a proposed rewording; written by the tenets module when a thread proposes or amends a tenet and when the operator answers it.").secs().rows("cairn://p/PROJECT/tenets/N")]),
    never(
        "Tenet evidence",
        Reason::Derived,
        &[t("tenet_evidence", "One row per judgment of a tenet event against one approved tenet, with its sign, confidence, model and any dismissal or wake consumption; written by the tenets evidence worker when it judges an event and by the dismissal and wake code when evidence is dismissed or consumed.").secs(), t("tenet_evidence_events", "One row per source event (a cairn URI with its kind and text) queued for tenet judgment, with its dedupe key, state, attempt count and next attempt time; written by the tenets evidence code when a source event is recorded and by the evidence worker as it claims and finishes it.").secs()],
    ),
    never(
        "Tenet structure",
        Reason::Derived,
        &[t("tenet_governs", "One row per target (a URI, path, crate or symbol) that a tenet governs, kept for display and blast-radius queries; written by the tenets structure code when a tenet's governs list is set."), t("tenet_boundaries", "One row per unordered pair of tenets that balance each other, with an optional note; written by the tenets structure code when a tenet's boundary list is set.").secs()],
    ),
    never(
        "Check bookkeeping",
        Reason::Bookkeeping,
        &[
            t("check_audit_findings", "One row per audit finding (rule, table, file, statement and excerpt) raised against a check observation; written by the check cache when a fresh check observation is recorded."),
            t("check_compile_holds", "One row per compile-check hold keyed by job and check, tracking whether the held compile is intent, held, rearmed to a successor commit or retired; written by the compile-check store when a turn-end compile check is recorded, held or retired."),
            t("check_deferred_tests", "One row per test deferred out of a check observation, with its duration and attempt count; written by the check cache when a fresh check observation records its deferred tests."),
            t("check_in_risk_calibrators", "One row per calibrator version of the pre-merge check-in risk model, holding its specification JSON, models and an active flag; written by the check-in risk store when a calibrator is registered or updated."),
            t("check_in_risk_evaluations", "One row per pre-merge risk evaluation of a head commit against its base, holding predicted compile, lint and test risks, scoring inputs and status; written by the check-in risk store when an evaluation is queued and when it completes or fails."),
            t("check_in_risk_outcomes", "One row per observed outcome attached to a check-in risk record, a witness suite run with whether it passed and the observations behind it; written by the check-in risk store when a check result is attached to the risk record."),
            t("check_lane_adoption_waiters", "One row per consumer waiting on another request's check lane to finish and adopt its observation, with its state and the observation it received; written by the lane adoption store when a consumer joins a lane and updated as the lane settles."),
            t("check_lane_adoptions", "One row per check lane granted to a request attempt to adopt a running check on an executor, with the checks it covers, its state, the executor and the observation it produced; written by the lane adoption store when a lane is granted and updated as it is recorded, stopped or lost."),
            t("check_main_filtered_receipts", "One row per main-lane check observation on a landed commit that was filtered rather than promoted, keeping the verdict platform, input hash and config revision; written by the check promotion ledger when a landed batch's observation is judged filtered.").ms(),
            t("check_main_promotions", "One row per check observation promoted onto a landed main commit, keeping its verdict platform, input hash and config revision; written by the check promotion ledger when a main-lane observation lands and is promoted.").ms(),
            t("check_observation_passes", "One row per check observation holding its per-test pass bitmap and durations; written by the check passes store when a check observation is recorded with its plain pass results."),
            t("check_observation_relabels", "One row per check observation whose recorded executor platform or architecture was corrected, with the corrected values and reason; written only by the 0272 migration backfill, and nothing writes it any more.").ms(),
            t("check_pass_backlog_state", "One row (id 1) tracking the background fold that moves older per-test pass records into check_observation_passes, with its cursor, page counts, page hold times and resume time; written by the check passes store on each fold page.").secs(),
            t("check_requests", "One row per check request: a request to run a check suite at a commit, with its state, consumer, requester, priority, observation, cadence and merge-queue fields; written by the check request code when a request is filed and as it is planned, answered, superseded or resolved.").rows("cairn://p/PROJECT/check-requests/N"),
            t("check_result_cache", "One row per cached check verdict (exit code, pass or fail, output tail, duration and executor) keyed by project, tree hash, input hash and check name; written by the check cache when a check finishes and updated when its infra streak or config revision changes.").ms().units(&[("infra_escalated_at", TimeUnit::Seconds)]),
            t("check_result_commit_aliases", "One row per commit that reuses a check verdict already recorded for the same tree and input hash, pointing at its source observation; written by the check cache when a commit is aliased to an earlier observation.").ms(),
            t("check_result_workspace_aliases", "One row per workspace check verdict reused under a config store revision, pointing at its source observation; written by the config publication path when a check result is aliased to a published configuration.").ms(),
            t("check_test_roster", "One row per test in a project check's ordered roster, with its ordinal position; written by the check passes store when a check's test list is first assigned ordinals."),
            t("check_transport_owners", "One row per owner (such as a check request or write wave) holding a check transport payload digest for one slot; written by the check transport store when a payload is attached to an owner and deleted when owners are released."),
            t("check_transport_payloads", "One row per stored check transport payload (its JSON body and byte length) keyed by project and content digest; written by the check transport store when a payload is stored for a check request or write wave."),
            t("check_transport_pins", "One row per project and digest pin that keeps a check transport payload alive, with the time it was attached; written by the check transport store when a payload is pinned to a slot."),
            t("suite_memory_evidence", "One row per test suite, executor class, OS and architecture holding the learned peak process memory and out-of-memory kill evidence that admits suite runs; written by the fleet resource profiles when suite evidence is recorded after a run or an OOM kill."),
            t("turn_end_check_attempts", "One row per turn-end check attempt for a job, with its state, sealed commit, check plan, cancelled lanes, conflict and timings; written by the turn-end check code when a turn ends and its checks are planned, claimed and settled.").ms(),
            t("write_check_waves", "One row per write-triggered check wave for a job tool use, holding its snapshot, summary, convergence and delivery state; written by the write-wave durable store when a write's checks are saved and when they complete."),
        ],
    ),
    never(
        "Notifications",
        Reason::Derived,
        &[
            t("operator_notifications", "One row per notice for the operator (an open question, a failed agent, a PR ready to review and similar) with its cause, resolution and owed time; written by the stored notifications store when a cause arises and updated as it is answered, resolved or goes stale.").secs(),
            t("operator_notification_dismissals", "One row per operator-dismissed notification entry within a project; written by the notifications module when the operator dismisses a notice.").secs(),
            t("parent_wakes", "One row per wake owed to a parent thread by one of its children (a question, a failure or a state change), with its state, due time and attempt count; written by the stored parent-wake store when a wake is owed, handed over or delivered.").secs(),
        ],
    ),
    never(
        "Fact log and route firings",
        Reason::Derived,
        &[t("fact_log", "One row per recorded fact (an ingress event, a GitHub comment or a project notice) with its source, identity, summary and route state; written by the fact log store when a source event is recorded and updated as routing claims and finishes it.").ms(), t("fact_log_wakes", "One row per recipient's wake count for a run of facts from one source, with when it opened and when it was delivered; written by the fact log store when a fact wakes a job and by the route worker when held wakes are re-armed.").ms().units(&[("deliver_after", TimeUnit::Milliseconds)]), t("route_firings", "One row per route firing (a fact matched to a route, with its sequence, status, sink and error) keyed by route and scope; written by the route firing store as routes dispatch facts and as each firing settles.").ms().rows("cairn://p/PROJECT/routes/ID/history/SEQ")],
    ),
    never(
        "Wake subscriptions",
        Reason::Bookkeeping,
        &[t("wake_subscriptions", "One row per subscription that wakes a job when matching sources or fact kinds arrive, with its state, mute, one-shot flag and match phrase; written by the attention wake store when a job subscribes and by wake routing when a one-shot subscription fires.").secs(), t("suppressed_wakes", "One row per wake held back from a job (its source, fact kind, occurrence count and content) until it can be delivered; written by the side-channel message code when a notice is queued for a job and by attention when a pending one is claimed for delivery.").secs()],
    ),
    never("Todos", Reason::Derived, &[t("todos", "One row per todo item of a job's todo list, with its content, status, priority, active form and position; written by the todos module when an agent replaces, appends to or updates its todo list.").secs().rows("cairn://p/PROJECT/N/E/NODE/todos")]),
    never(
        "Metrics",
        Reason::Derived,
        &[
            t("metrics", "One row per metric, a named number a project reads on a schedule or receives as pushed readings, with its SQL, cadence, owner, alert settings and status; written by the metrics store when a metric is defined and updated as it is read, transferred, retired or marked unavailable.").rows("cairn://p/PROJECT/metrics/NAME"),
            t("metric_readings", "One row per reading of a metric (its value, sample count, status, revision and error) from a scheduled attempt or a pushed reading; written by the metrics store when an attempt begins, finishes or is fenced as failed, and when a push is accepted.").rows("cairn://p/PROJECT/metrics/NAME"),
            t("metric_alert_events", "One row per alert transition of a metric (fired or cleared) with the reading that caused it and the alert settings in force; written by the metrics store when a reading moves a metric's alert state.").rows("cairn://p/PROJECT/metrics/NAME"),
            t("issue_criteria", "One row per success criterion on an issue, comparing a named metric with a threshold over a window, with its state, baseline and judged value; written by the criteria store when an issue files, edits, starts, freezes, drops or judges a criterion."),
        ],
    ),
    never(
        "Execution output",
        Reason::Noise,
        &[t("job_terminals", "One row per terminal, a shell or command process run for a job or project, with its command, status, exit code and output tail; written by the terminal service in cairn-mcp when a terminal starts, exits, is lost or restarts.").secs().rows("cairn://p/PROJECT/N/E/NODE/terminal/SLUG"), t("execution_outputs", "One row per captured terminal output, its log file under the output root with owner URI, capture completeness, expiry and eviction; written by cairn-core-base output capture when a terminal output is attached, finalized, resolved or pruned.").secs()],
    ),
    never(
        "Service logs and workflow records",
        Reason::Noise,
        &[
            t("service_log", "One row per project service event, a lifecycle transition, stderr line or call record, pruned to the newest 5,000 per service; written by cairn-fleet's project service log when a service starts, prints or is called.").ms().rows("cairn://p/PROJECT/services/NAME/log"),
            t("workflow_call", "One row per in-flight agent call spawned by a workflow run, linking the call run id to the workflow run, dispatch ordinal and prompt hash it must journal on completion; written by cairn-workflow's journal when the call starts and deleted when it finalizes.").secs(),
            t("workflow_journal", "One row per workflow agent() result, keyed by workflow run and dispatch ordinal with its prompt hash, so a restarted workflow replays it instead of calling again; written by cairn-workflow's journal when a call resolves.").secs(),
            t("workflow_progress", "One row per workflow phase or log line, appended in order per node job for the workflow monitoring panel; written by cairn-workflow's progress recorder when a workflow calls its phase() or log() verbs.").secs(),
            t("workflow_run", "One row per live workflow run, holding the script path, args and branch anchor needed to re-spawn it after a crash; written by cairn-core's workflow job code when a run is prepared, and deleted when it reaches a terminal outcome.").secs(),
        ],
    ),
    never(
        "Bucket objects, blobs and uploads",
        Reason::Noise,
        &[t("bucket_blobs", "One row per blob in the install-wide bucket blob store, with its size and last verification time, and state present or collecting while garbage collection claims it; written by cairn-core's bucket commit and gc code when a blob is verified or collected.").ms(), t("bucket_objects", "One row per act on a bucket path, a binding or tombstone with its sha256, size and creator, linked to the next act through superseded_by; written by cairn-core's bucket commit and delete code when a thread writes or deletes a file.").ms().rows("cairn://p/PROJECT/THREAD/buckets/NAME"), t("bucket_uploads", "One row per upload lease on a bucket path, shielding its blob from collection while open, with mutation, sha256, expiry and state (open, committed, refused, expired); written by cairn-core's bucket commit, transfer and gc code when an upload is leased or settles.").ms()],
    ),
    never("PR title and body", Reason::Derived, &[t("merge_requests", "One row per pull request Cairn tracks, owned by a job or a PR action run, with branches, status, check state, merge commit and GitHub sync fields; written by merge-request submission and base-advance code in cairn-core when a PR is submitted or advanced.").secs().rows("cairn://p/PROJECT/pull-requests")]),
    never(
        "Task and launch prompts",
        Reason::Derived,
        &[
            t("delegated_packets", "One row per delegated work packet an execution hands to a child job, with its status, materialized node ids, the prompt while pending and its spec; written by cairn-workflow's delegated packet store when a packet is inserted or updated.").secs(),
            t("prepared_ordinary_launches", "One row per ordinary agent launch queued for admission, holding its prompt, model, session and turn, agent config and launch route so it can be started when admitted; written by cairn-db's runtime admission store when a launch is enqueued or persisted.").secs(),
            t("prepared_runtime_calls", "One row per prepared runtime call admission, keyed by its admission request, holding the run id and the prepared call JSON; written by cairn-db's runtime admission store when a call is enqueued.").secs(),
        ],
    ),
    never(
        "Queued operator input",
        Reason::Derived,
        &[t("queued_messages", "One row per message queued for a job's agent, an operator message or question answer waiting for delivery at a tool boundary or turn end; written by cairn-core's queued-message code when text is queued, edited, claimed or deleted.").secs()],
    ),
    never(
        "Message edits and operator deliveries",
        Reason::Derived,
        &[t("message_replacements", "One row per operator edit that replaces a message in a sent turn, from reservation through installation or failure, with its cut point, continuation and new session and run; written by cairn-db's replacement store when an edit's stage changes.").secs()],
    ),
    never(
        "External channel outbound",
        Reason::Derived,
        &[t("channel_outbound", "One row per message or question bound for an external channel, with its kind, status, provider ids, retry attempts and resolution; written by cairn-core's channel ledger and operator messaging when outbound items are queued, sent, retried or resolved.").ms()],
    ),
    never(
        "Stream buffers and injections",
        Reason::Derived,
        &[
            t("message_streams", "One row per streamed assistant message in a run, with its sequence, status (open, finalizing, finalized or aborted) and final event; written by cairn-session's stream store when a stream opens, finalizes or aborts.").secs(),
            t("message_stream_chunks", "One row per appended text chunk of a message stream, with its kind, index and character count; written by cairn-session's stream store when chunks are appended, and deleted by the security remediation rebuild.").secs(),
            t("pending_injections", "One row per text queued for injection into a provider session (a user message, terminal context or system note) with its priority and pending, injected or cancelled status; nothing writes it any more.").secs(),
        ],
    ),
    never(
        "Skill prompts and configurations",
        Reason::Derived,
        &[t("snapshot_skill_prompts", "One row per distinct skill prompt text, keyed by its sha256, which execution snapshots name instead of copying; written by cairn-db's skill prompt store (INSERT OR IGNORE) when a snapshot is stored, and never deleted."), t("skill_configs", "One row per workspace or project skill configuration with its prompt, allowed tools and model; nothing writes it any more.").secs(), t("action_configs", "One row per action definition, a command template with input and output schema and tool name, scoped to a workspace or project; written by cairn-core's action config queries when an action is created, copied, updated or deleted.").secs()],
    ),
    never(
        "Supersession reasons and run errors",
        Reason::Noise,
        &[
            t("execution_supersessions", "One row per supersession of an execution on an issue, naming the superseded execution, its successor if any, the reason and the actor; written by cairn-core's gate code when gates reheld an execution or a withdrawal cancelled it.").secs(),
            t("tenet_supersessions", "One row per tenet an approved tenet supersedes, naming the successor and the superseded number, with who added it and when if added after approval; written by cairn-core's tenet writes when a proposal is made or an operator adds a supersession.").secs().rows("cairn://p/PROJECT/tenets/N"),
            t("action_runs", "One row per run of a recipe node's action within an execution, with status, inputs, output, error, parent job and timing; written by cairn-core's action execution when runs block or update, and by cairn-attention when a run is created.").secs(),
        ],
    ),
    never(
        "Credentials",
        Reason::Secret,
        &[
            t("account", "One row for the Cairn account this install is connected to (user, email, plan, JWT expiry and org memberships); written by the account manager when the account connects, refreshes its token or disconnects.").secs(),
            t("account_credential_events", "One row per provider sign-in event (started, completed, failed or cancelled) for a Claude, Codex or Agy subscription, with its initiator and any authorizing decision; written by the orchestrator account events journal when a sign-in starts or settles.").secs(),
            t("anon_device", "One row for this install's anonymous device identity, holding the device JWT the cloud embed gateway uses when no account is connected; written by the account device code when the device registers or refreshes its token.").secs(),
            t("authority_grants", "One row per authority grant, the recorded approval that lets a scoped action proceed, with its scope, lifetime, audience and consumed or revoked state; written by cairn-db authority storage when a grant is minted, consumed, revoked or labelled.").secs().rows("cairn://grants?view=grants"),
            t("authorization_events", "One row per approval-required authorization decision, with its outcome, scope, reason and any grant it cited; written by cairn-db authority storage when a decision is recorded.").time(TimeUnit::Mixed).rows("cairn://grants?view=decisions"),
            t("disclosure_actions", "One row per step of a credential-disclosure response (revoke leases or grants, inventory, quarantine, rebuild, purge, repair, release, rotation confirmed), in order per incident; written by the security remediation store as each step runs.").secs(),
            t("disclosure_affected_records", "One row per durable record found to carry a disclosed credential, with its sink, locator, match count and disposition, never the matched text; written by the security remediation store when a record is found and when its disposition settles.").secs(),
            t("disclosure_incidents", "One row per credential disclosure incident (a registry secret found in a store, or declared by an operator), tracking status from open to resolved, what revocation took and whether rotation is still required; written by the security remediation store.").secs(),
            t("executor_enrollment_grants", "One row per single-use enrollment grant, keyed by token hash, that admits an executor, companion or remote client device to enroll, with its expiry and consumption; written by device enrollment and the remote client flow when a grant is created, redeemed or retired.").secs(),
            t("executor_enrollments", "One row per enrolled device credential (executor, companion or remote client) keyed by endpoint, with current and superseded credential hashes, expiry and revocation; written by device enrollment and the remote client flow on enroll, rotate, rename or revoke.").secs(),
            t("github_app", "One row for this install's GitHub App configuration (app id and slug, private key, webhook secret, installation id and relay mention counters); written by the GitHub credentials code when the app credentials are saved or updated.").secs().units(&[("relay_last_unmapped_at", TimeUnit::Text)]),
            t("github_installations", "One row per GitHub App installation visible to this install (account login, account type, installation id); written by the GitHub invoke path when installations are reconciled, removing those no longer listed.").secs(),
            t("grant_uses", "One row per cited batch item, terminal or REPL run that used a standing grant label, with its command, executor, surface and exit code, as evidence of use and never an approval; written by cairn-db authority storage when a cited run starts and ends.").secs().rows("cairn://grants?view=uses&label=NAME"),
            t("ingress_endpoints", "One row per ingress endpoint this install mirrors (an external URL that delivers events into a project through the relay channel), with its status, grant, rejections and orphan state; written by ingress when endpoints are refreshed or an orphan is deleted.").ms().units(&[("granted_at", TimeUnit::Text)]),
            t("issue_edit_provenance", "One row per issue edit that recorded who made it (actor label and appearance snapshot); written by the issue update path when an edit carries attribution.").secs(),
            t("mac_key_forced_removals", "One row per forced removal of a Mac approval key that cannot sign, requested on a device-owner check and effective 72 hours later; written by cairn-db Mac key storage when a removal is requested, cancelled or completed."),
            t("object_grant_events", "One row per event in an object-fetch grant's life (issued, served, refused, fallback, proof key registered, or a dropped-report gap), with its grantee, audience and whether a mirror reported it; written by the object plane grant journal and bucket events.").ms().units(&[("expires_at", TimeUnit::Seconds)]),
            t("relay_channel", "One row (id default) for the install's relay channel: channel id, sealed secret, signing and sealing keys, shared event cursor and delivery health; written by ingress channel code when the channel is registered, rejects or drains events, or is deleted.").text().units(&[("created_at", TimeUnit::Seconds), ("updated_at", TimeUnit::Seconds)]),
            t("remote_lifecycle_actions", "One row per lifecycle action a remote client requests on a job (continue, stop, restart node, resume from digest), with its actor; written by cairn-db remote lifecycle storage when the action is recorded.").secs(),
            t("secret_slots", "One row per secret slot a run requested through a secret_slot operator request, holding its reference, field spec, granting authority and request but never the value; written by cairn-db secret slot storage when a slot is recorded or cleared.").secs(),
            t("secret_store_escrow_events", "One row per operator act on the secret store's escrow or restore (recovery code issued, OpenBao configured or verified, backup configured, restored, refused or reset), with the principal and appearance; written by cairn-db secret store events when the act happens.").secs(),
            t("workspace_export_audit", "One row per workspace export from its start (principal, destination, format flags) to its settled outcome (success or the failing stage); written by cairn-db workspace export audit when an export starts and when it settles."),
            t("security_key_ceremonies", "One row per single-use security-key ceremony (one key tap challenged for one purpose within 120 seconds), settled once as consumed, cancelled, failed, changed, expired or superseded; written by cairn-db security key ceremony storage when it is opened and when it settles."),
            t("security_key_effect_claims", "One row per sealed-store effect a key tap authorized (secret slot supply, recovery code issue, reset or restore), claimed before the store is touched and settled done or refused; written by cairn-db security key effect storage."),
            t("security_key_events", "One row per enrollment, revocation or forced-removal act on a registered security or Mac approval key, with its principal and time in milliseconds; written by cairn-db security key storage in the same transaction as the key's state change."),
            t("security_key_proofs", "One row per verified key proof that settles a consumed operator-request or secret-slot supply ceremony, recording the key, algorithm, signature counter, coverage and signature checked; written by cairn-db security key ceremony storage on consumption."),
            t("security_keys", "One row per security or Mac approval key enrolled for this install's operator (pending, active or revoked tombstone), holding public key material, algorithm and signature counter; written by cairn-db key storage on enrollment, activation, use and revocation."),
            t("served_api_clients", "One row per client key for Cairn's served OpenAI-compatible API, stored only as a SHA-256 hash with a display hint, with its name, source (minted or imported) and revocation; written by cairn-db served API storage when a client is minted, imported or revoked.").secs().rows("cairn://models/clients/ID"),
        ],
    ),
    never(
        "Antigravity profile operations",
        Reason::Bookkeeping,
        &[t("agy_profile_operations", "One row per Agy profile with a pending operation, recording its phase (staging, staging login, remove logout or purge) and sign-in reference; written by the Agy profile orchestrator when a phase is set and when the operation is forgotten.")],
    ),
    never(
        "Executor, fleet and model records",
        Reason::Bookkeeping,
        &[
            t("executor_absence_incidents", "One row per executor, holding the JSON state of its executor-absence episodes; written by the fleet absence tracker when it saves an executor's state."),
            t("executor_absence_notices", "One row per executor-absence notice, keyed by idempotency key and stamped with delivered_at_ms once it is delivered; written by the fleet absence tracker when it saves notices and when one is delivered."),
            t("executor_preparation_refusals", "One row per executor and project recording why project setup was refused there (the failing command, program and diagnostic); written by the fleet preparation writer when a refusal is recorded and deleted when it is forgotten.").ms(),
            t("executor_reach_history", "One row per executor, holding its recorded reach reports as JSON (from attach and bootstrap probes); written by the fleet runner events module when it stores an executor's reach history."),
            t("executor_repairs", "One row per executor with its repair epoch (a count of repairs) and the time of the last repair; written by the fleet repair module (mark_repaired) each time an executor is repaired.").secs(),
            t("inference_deployment_loads", "One row per load attempt of an inference deployment, with requested, sent and finished times in milliseconds, an outcome of healthy or failed, and footprint and timing JSON; written by inference control as a load finishes and its timing and footprint are recorded.").ms(),
            t("inference_deployment_state", "One row per inference deployment with its current phase as JSON, the command that last changed it and its load progress; written by inference control when a deployment's phase or progress changes.").ms(),
            t("inference_deployments", "One row per inference deployment record (a profile placed on named machines, with source bginf or cairn and a JSON body); written by the inventory save in orchestrator/inference.rs when deployments change.").ms().rows("cairn://inference/deployments/ID"),
            t("inference_generated_profiles", "One row per profile revision produced by an inference generation, linked to its generation with profile and surface digests, the verification that promoted it, and an active flag; written by the generate module when a draft is promoted."),
            t("inference_generation_replacements", "One row per profile captured for regeneration by an open generation, with the prior generation and revision, the inventory revision, digests and the captured profile body; written by the generate replacement module at capture.").ms(),
            t("inference_generation_runs", "One row per job run marked as part of an inference generation, linking the run and its issue to the generation; written by the generate scope module when a run is marked.").secs(),
            t("inference_generations", "One row per profile generation for a job, with its state, draft profile and revision, verification link, attempts, outcome JSON and start and finish times; written by the generate, launch and lifecycle modules as a generation runs.").ms().rows("cairn://inference/generations/ID"),
            t("inference_machines", "One row per inference machine (a host in an inference pool), with its source and JSON body; written by the inventory save in orchestrator/inference.rs when machines change.").ms(),
            t("inference_models", "One row per registered inference model (its name, source and JSON body); written by the inventory save in orchestrator/inference.rs when a model is registered or removed.").ms(),
            t("inference_pin_moves", "One row per move of a profile's pin to another engine, with its digests, governance approval, verification and a state of verifying, moved or failed; written by the inference reverify module when a move starts and when it settles.").ms(),
            t("inference_profiles", "One row per inference profile, which describes how a model is run (weights, served name, engine, requirements), with its source and JSON body; written by the inventory save and profile save paths in orchestrator/inference.rs.").ms().rows("cairn://inference/profiles"),
            t("inference_requests", "One row per placement request for a model on a pool, from a requester, with state waiting, ready, failed or cancelled and the time of that state; written by the fleet model store when a request is asked, answered or cancelled.").ms().rows("cairn://inference/requests"),
            t("inference_runs", "One row per run of a model on a pool (requester, optional generation, profile and verification links, and an outcome of ready, failed or cancelled); written by the inference run module when a run starts and when it settles.").ms().rows("cairn://inference/runs/N"),
            t("inference_verifications", "One row per verification of a profile on a deployment, with its stage, an outcome of running, passed or failed, timings and footprint; written by the inference verify module and by the generate, profile and reverify paths as a check progresses.").ms(),
            t("machine_service_launches", "One row per launch of a project machine service, recording the machine, service key, resident or fleet gateway path, program, confinement and session; written by the project services launch module at each launch."),
            t("memory_kill_events", "One row per process killed for memory exhaustion, keyed by command or suite scope, executor class, platform and toolchain, with the kill time and event JSON; written by the fleet resource profile store and the executor resource path when a kill is observed."),
            t("model_pins", "One row per deployment holding a model pin, with the pinned model, its holder and the time it was set; written by the fleet model store when a pin is saved or deleted.").ms(),
            t("model_pool_preferences", "One row per inference pool with its warm model and idle override in seconds; written by the fleet model store when a pool preference is saved or cleared.").ms(),
            t("model_requests", "One row per request through the served model API, recording the client, model asked and sent, status, tokens, latency and outcome (answered, refused, upstream error or client closed); written by the served API store after each request.").ms(),
            t("pipe_floor_engagements", "One row per fresh-pipe floor engagement on a host, the guard that holds new process starts while the host is short of space; its opening and clearing readings, census and reclamation state are written by the pipe floor store."),
            t("pipe_floor_releases", "One row per release step within a pipe floor engagement, recording the run and job, whether the leader process exited, bytes before and after, and any surviving descendants; written by the pipe floor store when a release is recorded."),
            t("preview_captures", "One row per route captured in a branch preview pass, holding the commit, UI tree hash, route path and label and the image URI; written by the preview capture module (record_pass) after each pass.").ms(),
            t("preview_events", "One row per preview lifecycle event for a project branch (started, ready, opened, stopped, failed branch, cairn unavailable, waived), with its actor and source; written by the preview store when an event is recorded.").ms(),
            t("previews", "One row per project branch preview (runner, state from building through stopped, commit, ports, routes, URL, failure and times); written by the preview store on save and touch, and when a capture failure is recorded or cleared.").ms().rows("cairn://p/PROJECT/previews"),
            t("placement_defaults", "One row per job or thread holding a standing executor placement default (selector, the operator who set it, when it was set and whether it was cleared); written by the fleet placement default module when a default is set, cleared or noticed.").secs(),
            t("provider_limit_holds", "One row per job held behind a provider rate limit or credit boundary, with its backend, boundary source, retry time, launch attempts and state active, resolved, cancelled or superseded; written by the provider limit wake code and job admission.").secs().units(&[("retry_not_before", TimeUnit::Seconds)]),
            t("resident_kills_learned", "One row per process kill observed in an executor census, keyed by executor class, kill time and pid so that each kill is counted once; written by the fleet resource profile module when a census reports kills."),
            t("runner_events", "One row per runner event (for example runner started, executor attached, reach probed, or a journal gap), with the runner incarnation, executor, cause and detail, stamped with when the fact happened in milliseconds; written by the fleet runner events module and several execution and lifecycle paths."),
            t("usage_window_readings", "One row per captured usage window reading for a provider account (remaining percent, window, scope and reset time); written by the usage readings store each time usage is read.").secs(),
        ],
    ),
    never(
        "Embeddings, history tiers and caches",
        Reason::Derived,
        &[
            t("archival_blobs", "One row per archived history segment blob, keyed by the sha-256 of its bytes and holding them zstd-compressed; archive offload reads and deletes these rows once their bytes move into packs, and nothing writes it any more.").time(TimeUnit::Unwritten),
            t("cas_cache", "One row per content-store object cached locally, keyed by its sha-256 hash, holding the object bytes and when they were fetched; written by the content store when an object is cached and deleted when it is evicted.").secs(),
            t("checkpoint_command_cache", "One row per job's cached checkpoint command result (command, normalized form, exit code, commit, dirty flag and the time it ran); replaced by the execution cache each time the checkpoint command runs.").secs(),
            t("ci_logs_cache", "One row per cached GitHub Actions job log, keyed by run and job name; nothing writes it any more.").time(TimeUnit::Unwritten),
            t("codemap_cache", "One row per project and base commit holding its computed code map (file and edge counts and JSON) and when it was computed or invalidated; written by the code map module when a map is stored or a project is invalidated.").secs(),
            t("execution_history", "One row per execution's archived git history (base and tip SHA, pack and pack index or their hash, repository, landing owner and archived time); written by archive offload and the archive rewrite when history moves into or out of packs.").secs(),
            t("history_tier", "One row per archived history scope (an execution or a thread range), holding its content hash, size, row counts, reconstruction flags and its resolved, packed, evicted and drained times; written by the history pack catalog on publish and by eviction.").secs(),
            t("history_tier_runs", "One row per run belonging to an archived history scope, with its event row count and last event time; written by the history pack catalog when it maps a scope's runs and by eviction.").secs(),
            t("history_tier_sessions", "One row per session whose history is archived under a history tier scope, mapping the session to its scope; written by the history pack catalog when it maps a scope's sessions."),
            t("resource_embeddings", "One row per cairn:// resource URI holding its embedding vector, model, dimensions and text hash; written by the embeddings queries module when a resource is embedded and deleted when its embedding is removed.").secs(),
            t("session_skyline_cache", "One row per session holding its skyline cache summary (event and vibe counts and revisions, bar count, generation and update time); written by the session skyline bar store when built bars are saved.").secs(),
            t("session_skyline_cache_chunks", "One row per chunk of a session's skyline cache, holding that chunk's bars JSON under the cache generation; written with the session's skyline header, upserting changed chunks and trimming later ones."),
            t("turn_embeddings", "One row per agent turn holding its embedding vector, session, job, project, sequence, model and dimensions; written by the embeddings turns module when a turn is embedded and deleted during embedding rebuilds.").secs(),
        ],
    ),
    never(
        "Everything else",
        Reason::Bookkeeping,
        &[
            t("address_counters", "One row per numbering counter (kind and scope) holding the last short number given to a check request, check observation, message, run, run batch, operator request or artifact chain; written by insert triggers, the address numbering code and artifact writes."),
            t("agent_waits", "One row per parked tool call that waits on a condition (a timer, a run batch, a terminal or a question), with its state, deadline and resolution; written by cairn-core durable suspend when a turn parks and when the wait resolves or is cancelled.").ms(),
            t("analytics_rollup_backfill_state", "One row (id 1) recording whether the one-time analytics rollup backfill has finished and when, plus the reported-model cursor; written by cairn-analytics backfill.rs when a backfill pass completes and by queries.rs as models are reported.").secs(),
            t("app_boot_state", "One row (singleton) recording the version and build id of the running runner, when it booted, and the version it booted from while a rebuild notice is pending; written by cairn-core build_change.rs at boot and when the notice is cleared.").secs(),
            t("archival_backfill_state", "One row (id 1) recording when the one-time archive backfill that compressed events of torn-down executions finished and when file compaction completed; nothing writes it any more.").secs(),
            t("archival_progress", "One row per archival maintenance pass (the sweep, the archive offload and the remote migration) holding where that pass resumes, as a watermark or a cursor key; written by cairn-core-base archival progress.rs and remote_migration.rs as each pass advances.").secs().units(&[("watermark", TimeUnit::Seconds)]),
            t("archive_remote_migration", "One row (id 1) with the running totals of the pass that moves archived files into the S3 backend, plus the last pass, completion and halt; written by cairn-core-base remote_migration.rs and by cairn-core startup.rs when it first creates the row.").secs(),
            t("artifact_content", "One row per stored artifact body, keyed by execution and job, with its JSON data, version and timestamps; nothing writes it any more.").time(TimeUnit::Unwritten),
            t("artifact_reads", "One row per (reader job, artifact job, output chain) recording the artifact version that reader last read, so a confirmation applies to the version its confirmer saw; written by cairn-core artifact_reads.rs each time an agent reads an artifact.").secs(),
            t("ask_conditions", "One row per condition an approver defers onto a pending ask, which wakes the approver once its clauses hold or can never hold; written by cairn-core gates ask_conditions.rs when deferred, fired by the gate sweep and delivered.").secs(),
            t("attention_push_retirement_backfill", "One row (id 1) tracking the one-time pass that retires undelivered attention pushes whose referent already went terminal, with a rowid cursor so it resumes; written by cairn-attention retirement.rs as the pass starts, advances and completes.").secs(),
            t("attention_pushes", "One row per queued attention push to a job (a wake, review, question, catch-up or direct message), keyed for supersession and stamped when delivered or retired; written by cairn-attention push.rs and direct.rs when queued.").secs(),
            t("attention_read_cursors", "One row per watching job and watched child job, holding the last chat turn count the watcher was shown so a catch-up push delivers only turns it has not seen; written by cairn-attention push.rs and cairn-core attention_delivery.rs at delivery.").secs(),
            t("backup_instance", "One row (singleton) holding this install's stable backup instance id, which namespaces every backup key it writes; written by cairn-db backups.rs when the id is first minted or forked.").ms(),
            t("backup_runs", "One row per continuous backup pass (database, jj store or secrets stream) with its trigger, outcome, sizes and snapshot id; written by cairn-db backups.rs when a pass starts, finishes, is interrupted or is pruned.").ms(),
            t("branch_advance_acceptances", "One row per install attempt of a prepared branch, recording head before and after, dropped commits and whether the install was accepted, abandoned, unknown or dismissed; written by base_advance preparation.rs at install and settlement.").secs(),
            t("branch_catch_up_events", "One row per audit event on a branch's merge catch-up mode (set, cleared, expired, reviewed, merged, merge_conflicted, merge_refused, landing_merged, landing_refused_review); written by the merge catch-up code as the mode changes.").secs(),
            t("branch_catch_up_modes", "One row per branch an operator has put in merge catch-up mode, naming the owning job, the review-required paths and the base commit last reviewed; written by cairn-core catch_up.rs when the mode is set, reviewed or ended.").secs(),
            t("branch_conflict_clock", "One row per project branch holding the sequence number of its latest conflict-episode observation and the last sequence applied; written by cairn-core conflict_wake.rs when an observation begins and when it is applied."),
            t("branch_conflict_episodes", "One row per merge-conflict episode on a branch, open or closed, recording its source and base heads, conflicting paths, owning job and delivery state; written by cairn-core conflict_wake.rs when observed, delivered and closed.").secs(),
            t("branch_regenerations", "One row per regenerable path group that a replay left stale on a branch, tracking the batch that regenerates it from pending through running to succeeded, failed, superseded or cleared; written by base_advance regenerate.rs."),
            t("cached_result_slimming_state", "One row (id 1) tracking the one-time pass that drops passing results from stored check-result cache rows, with its rowid cursor and completion time; written by cairn-core cached_result_slimming.rs as it pages and when it finishes.").secs(),
            t("cairn_schema_migrations", "One row per schema migration applied to this database, with its version, name and when it ran; written by the migration runner in cairn-db when a migration commits.").secs(),
            t("channel_ask_action", "One row per ask (a question or permission prompt) that channels may answer, holding the lease a worker takes to run its domain effect, any park reason and when the effect finished; written by cairn-core channels ledger.rs as an answer is claimed, leased, parked or finished.").ms(),
            t("channel_ask_resolution", "One row per canonical ask holding the first answer that won, with its winning provider, conversation and surface, as a first-answer-wins claim; written by cairn-core channels ledger.rs when the first answer is claimed and when its domain effect finishes.").ms(),
            t("channel_conversation_binding", "One row per channel conversation and target it is bound to (the target a channel message routes to), with the message classes it carries; written by cairn-core channels ledger.rs when a binding is set, changed or removed.").secs(),
            t("channel_cursor", "One row per external channel holding the highest inbound rowid already consumed, so polling resumes after it; written by cairn-core channels ledger.rs advance_cursor when inbound messages are consumed."),
            t("channel_state_card", "One row per channel conversation and subject that shows a live status card, holding its desired and rendered fingerprints, retry schedule, status and pin attempt; written by cairn-mcp state_card.rs and discord_surfaces.rs as the card renders, pins and settles.").secs(),
            t("checkpoint_runs", "One row per run of a checkpoint node's command, pass or fail, with its attempt number, commit, exit code and output tails, which drives the auto-fix loop; written by cairn-workflow checkpoint_runs.rs when each checkpoint command finishes.").secs(),
            t("codex_pool_servers", "One row per shared Codex app-server this runner started, from its start until its exit is confirmed, while it holds a resident process unit on its lane; written by runtime_admission.rs when a server starts, exits or is removed at boot.").secs(),
            t("codex_watchdog_leases", "One row per Codex provider turn armed under the watchdog, holding its phase, deadlines, last progress and heartbeat times and lease state; written by cairn-session watchdog_ledger.rs and by core watchdog_recovery.rs.").secs(),
            t("codex_watchdog_lifecycle", "One row per watchdog event on a Codex provider turn (armed, heartbeat, expired, recovery claimed, terminalized, successor started), an append-only evidence ledger; written by cairn-session watchdog_ledger.rs at each event.").secs(),
            t("command_contention_profiles", "One row per executor class and compile and light job count, holding the recent slowdown multipliers observed for commands started under that stated load; written by cairn-fleet resource_profiles.rs after each observed run."),
            t("command_duration_profiles", "One row per canonical command identity, executor class, platform, toolchain and warmth, holding the recent successful durations used to predict how long that command takes on that machine; written by cairn-fleet resource_profiles.rs after each successful run."),
            t("command_outcome_history", "One row per recent completion of a canonical command on one executor, recording whether it completed, stalled, timed out or was killed, pruned after seven days; written by cairn-fleet reliability.rs when a command finishes."),
            t("command_resource_profiles", "One row per canonical command identity, executor class, platform and toolchain, holding learned peak memory, disk, duration and process-peak aggregates used to reserve capacity for check commands; written by cairn-fleet resource_profiles.rs after each observed run."),
            t("compile_facts", "One row per attempt to compile a git tree, recording whether it builds, does not build or was not run, with rustc error locations and the failing crate; nothing in src-tauri writes it on this branch.").ms(),
            t("condition_evaluations", "One row per evaluation of a recipe condition node within an execution, with its outcome, result port and any error message; written by the condition evaluator in cairn-workflow when a condition node runs.").secs(),
            t("config_disables", "One row per configuration key switched off for one entity type in one project; written by cairn-core's config disable queries when a key is disabled or enabled again.").secs(),
            t("cut_resume_ledger", "One row per restart-resume transition of a cut turn (an attempt, a give-up, a receipt or an unreadable event), with its attempt count and first attempt time; written by cairn-db's cut-resume ledger when a transition is recorded or backfilled.").secs(),
            t("cut_resume_pack_backfill", "One row per turn and run pair whose archived packed history the cut-resume ledger must still read back; written by cairn-db's cut-resume ledger when a cut episode's archived runs are queued for backfill."),
            t("delegated_packet_backfill_state", "The singleton progress row (id 1) of the delegated-packet backfill, holding its scan cursor, rows moved and completion time; written by cairn-workflow's delegated packet backfill as it moves inline packets into the table.").secs(),
            t("delivery_receipts", "One row per fact queued or delivered to one recipient thread or job, with its wake level, state (queued, delivering, delivered, withdrawn or dropped) and last refusal; written by cairn-attention's wake store when a receipt is created, re-leveled, refused or closed.").ms(),
            t("discord_surface", "One row per Discord category or channel Cairn manages for a project, issue thread or ambient home, with its desired and observed state and retry schedule; written by cairn-core's Discord intent and channel seeding when a surface is locked or seeded.").secs(),
            t("doc_references", "One row per document path attached to an issue as a reference, with its attach time in milliseconds; written by cairn-core's docs module when a document is attached to or detached from an issue.").ms(),
            t("effect_outbox", "One row per queued side effect (kind, dedupe key and payload) with its pending, running, done or failed state, attempt count and retry time; written by cairn-db's outbox as effects are queued, drained, retried and marked done or failed.").secs(),
            t("embedding_state", "The singleton row (id 1) recording the workspace embedding space (provider, model and vector widths), the install boundary and the turn-embedding walk; written by cairn-core's embedding code when the space is purged and recorded or the walk advances.").secs().units(&[("created_at", TimeUnit::Unwritten), ("install_boundary", TimeUnit::Seconds)]),
            t("event_read_tokens", "One row per event whose read tool output was token-metered, holding the ordered per-target segment token counts and their total; written by cairn-session's stream store when a read tool result is stored.").secs(),
            t("event_vibes", "One row per event with its rendered color, phase and friction vibe, the model that produced it and a revision counter; written by cairn-core's embedding queries when an event's vibe is upserted.").secs(),
            t("execution_agent_edits", "One row per edit to an execution's agent snapshot, recording the changed keys and the before and after models and selection; written by cairn-core's snapshot edit path when an agent in an execution is changed.").secs(),
            t("execution_gates", "One row per gate predicate holding an execution back, with when it was satisfied or foreclosed and the issue it waits on; written by cairn-workflow's gate store when gates are inserted, judged, foreclosed, re-sequenced or deleted.").secs(),
            t("execution_queue", "One row per event in a runner's queue journal for a cell request (queued, offered, claimed, completed, cancelled or expired), with the executor and any decline reason; written by cairn-fleet's queue journal as requests move through the queue.").ms(),
            t("execution_queue_closed_incarnations", "One row per earlier runner incarnation whose open queue entries were closed by a later runner start, with how many were expired; written by cairn-fleet's expire_previous_incarnations when a runner starts.").ms(),
            t("execution_trigger_sources", "One row per source job that triggered an execution, linking the job to the execution it started; written by cairn-core's trigger recording when an execution is started by jobs, and deleted with those jobs.").secs(),
            t("executions", "One row per execution, a recipe run filed against an issue or project, with its status, lifecycle, snapshot, queue state and gate standing; written by cairn-core's execution layer when an execution is filed and as its snapshot, status or lifecycle changes.").secs().rows("cairn://p/PROJECT/N/executions/SEQ"),
            t("executor_leases", "One row per lease that reserves an executor's capacity for a job or thread until it is released or expires; written by cairn-db's executor lease store on acquire, quiesce, renew, resize and release."),
            t("feed_cursors", "One row per feed home (a thread or node) recording the last post acknowledged and the last issued feed page token; written by cairn-db's feed store when a feed page is issued, acknowledged or skipped to now.").secs().rows("cairn://p/PROJECT/N/E/NODE/feed"),
            t("file_changes", "One row per file a job changed, with its change status, added and deleted line counts and any previous path; written by cairn-core when a job's changed files are stored at landing or recorded through the file-changes route.").secs(),
            t("headline_read_cursors", "One row per reader and thread recording the last headline the reader has seen, when, and on which appearance; written by cairn-core's headline store when a reader marks headlines seen or a thread's cursor is handed over.").secs(),
            t("held_publications", "One row per publication attempt held back instead of landing on its branch, with its commits, status (held, unpublished, landed or stranded) and last error; written by cairn-core's held publication code as attempts are held, retried, settled or landed.").secs(),
            t("host_network_episodes", "One row per observed outage of this host's network, from the first observation that confirmed it to the first usable route, with notice acknowledgements; written by cairn-db's host network store on outage start, end and notice claims.").secs().units(&[("unobserved_gap_from", TimeUnit::Seconds), ("unobserved_gap_to", TimeUnit::Seconds)]),
            t("host_offline_relaunches", "One row per run whose launch failed during a host network outage and is owed a successor launch, with its state (owed, launched, abandoned or failed); written by cairn-core's ordinary admission when the launch is owed and when it settles.").secs(),
            t("human_base_merge_policy_events", "One row per change to a project's human base-merge approval policy, with the prior and new policy and the principal who changed it; written by cairn-core's human base-merge policy code when the policy is set.").secs(),
            t("ingress_events", "One row per event received at an inbound ingress endpoint, with its delivery key, sender, body and whether it was delivered or undeliverable; written by cairn-core's ingress module when an event is recorded and when old events are pruned.").ms().units(&[("received_at", TimeUnit::Text)]),
            t("integrity_sweep_state", "The singleton row (id 1) recording when the background whole-database integrity sweep last completed; written by cairn-db's record_integrity_sweep when a sweep finishes.").secs(),
            t("issue_endorsements", "One row per principal's endorsement of an issue, with its reason, start time and end time once withdrawn; written by cairn-core's issue endorsement code when an endorsement is set or withdrawn and when a release ends it.").secs(),
            t("issue_endorsement_events", "One row per endorsement action on an issue (endorse or withdraw), with the principal, reason, cause and the agent appearance that acted; written by cairn-core-base's endorsement event writer whenever an issue endorsement changes.").secs(),
            t("issue_duplicate_resolutions", "One row per issue resolution generation that closed the issue as a duplicate of an owner issue, with the time it was recorded; written by cairn-core's duplicate resolution code when an issue is resolved as a duplicate.").secs(),
            t("issue_filing_candidates", "One row per ranked candidate issue returned by an issue filing lookup, keyed by the lookup's issue and rank; written by cairn-core's filing receipt code when the lookup is recorded."),
            t("issue_filing_lookups", "One row per issue filing lookup receipt, recording whether similar issues were shown, empty or unavailable, the gate used and the elapsed milliseconds; written by cairn-core's filing receipt code when the lookup replies.").secs(),
            t("issue_workspaces", "One row per issue and execution holding its saved workspace layout (surface, layout JSON, schema version and revision); written by cairn-transport's issue workspace save when a layout is saved.").secs(),
            t("jj_branch_recoveries", "One row per jj branch or store recovery that is fenced or repaired, with its scope, phase, repair attempts and next repair time; written by the orchestrator branch recovery when an operation is fenced and when a repair runs.").secs(),
            t("jj_reconcile_incoming_files", "One row per file an incoming bookmark changes in a conflict-resolution session, classified as conflicting or clean on retry with its marker disposition; written by the conflict session when the session file set is recorded and when a marker is resolved.").rows("cairn://p/PROJECT/N/E/NODE/rebase"),
            t("jj_reconcile_intents", "One row per requested reconcile of a bookmark onto a destination commit in a jj store, with its target branch, status, lease and trigger sources; written by base-advance preparation and the conflict session when queued, and by retirement when superseded.").secs().units(&[("lease_expires_at", TimeUnit::Unwritten)]).rows("cairn://p/PROJECT/N/E/NODE/rebase"),
            t("jj_reconcile_items", "One row per bookmark inside a jj reconcile intent, with its workspace path, observed tip, status, failure kind, attempt count and suppression fingerprint; written by base advance and the conflict session as each bookmark runs, is replayed or is suppressed.").secs().rows("cairn://p/PROJECT/N/E/NODE/rebase"),
            t("jj_reconcile_quarantines", "One row per bookmark quarantined from automatic reconcile after a failure, keyed by project, store and bookmark, with failure kind, fingerprint and strike count; written by base advance and catch-up when a failure is recorded or a quarantine is lifted.").secs(),
            t("job_artifact_inputs", "One row per artifact version delivered to a consuming job as its input, keyed by consumer job, producer job and output name; written when artifact revisions are recorded at a job launch and when the delivered version advances.").secs(),
            t("job_browsers", "One row per browser webview a job or project has opened, with its slug, status, URL, title and last-active time; written by cairn-core-base browsers when a browser is opened, navigated, touched or closed.").secs().rows("cairn://p/PROJECT/N/E/NODE/browser/SLUG"),
            t("job_file_activity", "One row per file a job read, edited, created or deleted, taken from the transcript events of its tool calls; written by the session transcript recorder as events are recorded.").secs().rows("cairn://p/PROJECT/map"),
            t("job_history_revisions", "One row per job holding its history revision counter, send generation and provider-continuation-unsafe flag, which fence message replacements; written by the message replacement store as a job history is sent or replaced."),
            t("job_presence", "One row per job holding its latest file-touching verb, file paths and timestamp, that is, which files an agent is working on now; written by the session file-activity recorder on each tool call that touches files."),
            t("job_repls", "One row per REPL a job has started, with its slug, interpreter, generation, running or exited status and stored bindings; written by the REPL store as a REPL begins, exits, stores bindings or is orphaned by a host restart.").ms().rows("cairn://p/PROJECT/N/E/NODE/repl/SLUG"),
            t("jobs", "One row per agent job, a node or task run inside an execution or thread, with its status, branch, worktree and timestamps; written by the execution lifecycle as jobs are created, change turns and end.").secs().rows("cairn://p/PROJECT/N/E/NODE"),
            t("js_cell_state", "One row per key a JavaScript cell stored in its persistent state, owned by one job or thread, with the value as JSON and its byte size; written by the cell state store when cell code calls store or remove."),
            t("js_cell_state_owners", "One row per job or thread that owns JavaScript cell state, stamped with when its state last changed; written by the cell state store as a cell stores or removes a key."),
            t("landing_allocations", "One row per number a project allocated during landing, recording its kind, value, provisional name, branch and landed commit; written by the orchestrator landing record when an allocation is inserted.").secs(),
            t("main_cadence_backstop", "The single row holding the next due time, in unix milliseconds, of the main-cadence backstop sweep; written by the cadence backstop in cairn-core when the sweep is armed and each time it is rescheduled."),
            t("main_cadence_interruptions", "One row per main-cadence check pass that a runner stopped partway, keyed by project, check, platform and commit; written by the main-cadence check code when the runner stops, and deleted once the restart streak records it.").ms(),
            t("main_cadence_restart_streaks", "One row per main-cadence lane (project, check, platform) holding its runs cancelled by a restart and its last complete commit; written by the restart streak store in cairn-core when a restart cancels a run and when the lane next completes."),
            t("main_incident_budget", "One row per project holding the start of its current one-hour window and how many main-incident issues it has filed in that window, capped at 10; written by the main incident store in cairn-core when an incident issue is filed.").secs(),
            t("main_incident_fixes", "One row per fix link between a main-cadence incident issue and a fix issue, stamped with who linked it and cleared with who cleared it; written by the main incident store when a fix is linked or unlinked.").secs(),
            t("main_incident_sources", "One row per main-cadence check observation awaiting incident processing, marked processed once it is; a trigger on check result observations enqueues each main-cadence observation and the incident store drains the queue.").secs(),
            t("main_incidents", "One row per main-cadence incident generation, keyed by project, fingerprint and generation, with its failure class, signature and the issue that tracks it; written by the main-cadence incident code when an incident issue is filed.").secs(),
            t("merge_attempt_events", "One row per step of a merge attempt approval and landing journal, with its state, target and source refs, policy, approver and verification; written by the landing journal and the cairn-pr merge actions as each step is recorded.").secs(),
            t("merge_queue_batch_lanes", "One row per check lane a merge-queue batch seals, keyed by lane key, with the check request that runs it and the observation that settled it; written by the merge queue storage as a batch seals and its lanes settle."),
            t("merge_queue_batch_members", "One row per entry in a merge-queue batch, with its position in candidate order; written by the merge queue storage when a batch is formed, and immutable after that.").rows("cairn://p/PROJECT/merge-queue"),
            t("merge_queue_batches", "One row per merge-queue batch: a candidate built on an exact base with its pool, purpose, state, operational wait and claim generation; written by the merge queue storage on each batch transition.").rows("cairn://p/PROJECT/merge-queue"),
            t("merge_queue_entries", "One row per candidate in a project merge queue, keyed to an issue branch and head commit, with its priority, risk tier, state and operational wait; written by merge-queue check-in and the queue storage as entries are checked in, batched, landed or ejected.").rows("cairn://p/PROJECT/merge-queue"),
            t("merge_queue_events", "One row per merge-queue entry or batch state change, with the state it left, the state it entered, its wait and reason; written in the same transaction as each change and read by the queue latency and depth reports.").rows("cairn://p/PROJECT/merge-queue"),
            t("merge_queue_fixes", "One row per queue-fix repair opened for an ejected merge-queue entry, with its ejection, landed and original heads, deadline and settlement; written by the merge queue storage when an ejection opens a repair and when the repair settles.").rows("cairn://p/PROJECT/merge-queue"),
            t("merge_queue_incidents", "One row per merge-queue incident, a repeated landing failure with its signature, repair rounds and escalation time; written by the merge queue storage as an incident opens, counts a round and escalates.").rows("cairn://p/PROJECT/merge-queue"),
            t("merge_queue_outbox", "One row per follow-up effect a merge-queue transition owes, such as a harness outcome or operator notice, committed with the transition and delivered afterwards with retries; written by the merge queue storage when a transition is recorded."),
            t("merge_queue_project_state", "One row per project holding the adaptive batch-size cap for the merge queue ordinary pool, which additive increase and multiplicative decrease adjust; written by the merge queue storage when the cap moves."),
            t("merge_request_changed_files_backfill_state", "The single row holding the changed-files backfill cursor for merge requests: the rowid it has reached, how many it has filled and when it completed; written by the changed-files backfill in cairn-core as it runs.").secs(),
            t("node_scratch_replicas", "One row per machine holding a copy of a node scratch, recording the head commit it last synced, whether it holds writes the head does not, and any refused bytes; written by the node scratch owner as replicas sync or are refused.").ms(),
            t("node_scratches", "One row per node scratch, the persistent TMPDIR a node keeps across runs, with its owner URI, head commit, head sequence, written bytes and close time; written by the node scratch owner, lifecycle and put code as scratches open, advance and close.").ms(),
            t("paced_account_drains", "One row per provider account whose paced grant has drained, with the reset time of the window it drained under and the drain time; written by the pacing store in cairn-core when a grant account drains.").secs(),
            t("page_calls", "One row per call made against a thread page, such as a read, subscribe, write, navigation or diagnostic, with its actor, targets, outcome and detail; written by the page call log when a call is served or refused.").ms().rows("cairn://p/PROJECT/NAME/pages/SLUG/log"),
            t("parent_headline_cursors", "One row per child and parent thread pair recording the last headline id the parent has seen from that child and when; written by the headline store when a parent reads or marks a child headlines seen.").secs(),
            t("pr_conflict_probes", "One row per cached conflict probe of a branch source head against a base head within a project, storing the probe result as JSON; written by the merge-request conflict probe when a probe is computed for a head pair."),
            t("pr_node_port_fires", "One row per PR port (open, merge or close) fired on a recipe node within an execution, so each port fires at most once; written by the workflow PR port code when a node PR port fires.").secs(),
            t("pr_publish_attempts", "One row per attempt to publish a PR action run, numbered by cycle and attempt, with its input revision, outcome and start, settle and dispatch times; written by the workflow PR publish code as attempts start, dispatch and settle.").secs().units(&[("dispatched_at", TimeUnit::Milliseconds)]),
            t("pr_resolution_attributions", "One row per recorded merge or close of a PR merge request, naming the actor kind, identity, surface and lane snapshot that resolved it; written by the PR resolution code in cairn-pr when a merge request resolution is claimed.").secs(),
            t("pr_submissions", "One row per submitted generation of a merge request PR head, with branch, head and base commits and artifact version, exactly one current per merge request; written by the PR submission store when a head is submitted and superseded."),
            t("project_learned_requirements", "One row per machine capability a project's work was found to need, such as github-credential, keyed by project and requirement, with the executor and observation that taught it; written by the fleet learned-requirements store when a check's dependency fetch fails on a credential.").rows("cairn://executors"),
            t("project_library_trust", "One row per project whose library definitions under .cairn/ (agents, recipes, skills, workflows) the operator trusted, with the trusted checkout path and who trusted it; written by the library trust store when trust is granted, refreshed or revoked."),
            t("projects", "One row per project, a repository checkout Cairn manages under a short key, with its name, checkout path, default branch, hidden flag and upstream settings; written by the projects store when a project is created or its settings change.").secs().rows("cairn://p/PROJECT"),
            t("publication_legs", "One row per leg (plan, build, sign, publish, verify and so on) of a publication for one target, with its builder, state, reason, artifact location, start and end times; written by the publication store as each leg is added, updated, failed or abandoned.").ms(),
            t("publications", "One row per publication (an executor build, tool pin or desktop release), with its commit, trigger, shadow or live mode, queued, running or settled state and create and end times; written by the publication store as a publication is started, claimed, planned, settled or abandoned.").ms(),
            t("purpose_debts", "One row per purpose item granted to a remote machine whose end the runner has not yet confirmed, a debt that blocks its question until it is settled; written by the fleet purpose ledger when an item is dispatched, retired, confirmed or cleared.").ms(),
            t("quarantined_records", "One row per durable record (a sink and locator) withheld from serving because it holds a disclosed credential, linked to its incident, with its release time and who released it; written by disclosure remediation when it quarantines a record and updated when an operator releases one.").secs(),
            t("queue_comparisons", "One row per pairwise judgement the placement scorer made between two issues for a queued execution, with the text hashes, context version and scorer used; written by the placement job and overlap scorer when a comparison or overlap judgement is recorded.").secs(),
            t("queue_overrides", "One row per operator or agent move, unpin or park applied to a queued execution's place in the queue, with the actor, the before and after state, and the comparisons it relied on; written by the queue protection layer when such a mutation is recorded.").secs(),
            t("queue_placement_jobs", "One row per placement job that scores where a queued execution sits (insertion, rescore or premise), with its lease, state, attempt counts and summary delivery; written by the placement store and workers as jobs are requested, claimed, progressed and completed.").secs(),
            t("queue_placements", "One row per placement result for a queued execution, with its place, scorer, reason and status (applied or provisional); written by the placement store and demand code when a job files its outcome and when a placement is applied.").secs(),
            t("queue_position_locks", "One row per execution held at a queue position an operator or agent chose, recording who pinned it; written by the queue protection layer when an execution is moved and deleted when it is unpinned or leaves the queue.").secs(),
            t("queue_coverage", "One row per runner start, recording the latest point through which the queue observer confirmed it had watched decisions; written by the queue's coverage observer on each observation, so gaps in watching are visible.").secs().units(&[("observed_through", TimeUnit::Seconds)]),
            t("queue_decisions", "One row per seating decision the queue made for a runner, with its cause, the seat cap, and how many external waiters held seats before and after; written by the queue when it records a decision, and pruned with its child rows once it settles.").secs(),
            t("queue_seat_losses", "One row per queued member displaced from, or traded out of, a seat by a seating decision, with its old and new place and group and the cause; written by the queue with its queue_decisions row."),
            t("queue_summary_cursors", "One row per summary lane (pending or reconcile) holding the last job id a restart-safe scan delivered, so queue summaries page fairly across restarts; written by the placement passive summary pager after each page."),
            t("queue_thread_pressure", "One row per thread at each queue decision, recording how many of its waiters held seats at that decision; written by the queue with its queue_decisions row and pruned with it.").secs(),
            t("queue_turn_stop_outbox", "One row per agent turn the queue stopped after it lost a seat, held until the queue runner copies the stop into its own ledger; written inside the turn transaction by the queue's verified stop and marked published once copied.").secs(),
            t("queue_turn_stops", "One row per agent turn the queue stopped after it lost a seat, with the stop cause and the number of seated waiters the losing decision left; written by the queue when it publishes a turn stop from the outbox and pruned by age.").secs(),
            t("queue_unseated_wakes", "One row per queued member waiting for a seat in one wait cycle, with when it became ready, when it was seated, and when the wait closed unseated; written by the queue at each seating decision and pruned by age.").secs(),
            t("rebuilds", "One row per self-rebuild or update attempt on this install, with its boot ids, commits, launch intent, phases and frozen report, read at cairn://rebuilds; written by the rebuild ledger as its events arrive, through ingest, record_launch_intent and settle_update.").secs().rows("cairn://rebuilds/ID"),
            t("recipe_option_sets", "One row per distinct set of recipes a project's executions chose among, stored as JSON candidates keyed by a hash so each resolution names its exact question; written by the recipe resolver when an execution is created and the set is new.").secs(),
            t("recipe_resolutions", "One row per execution create, recording which recipe ran and why (named, chosen by the chooser, workspace default, or default after abstain), the chooser's own opinion, its overrides and each step's preview; written by the recipe resolver when an execution is created.").secs(),
            t("ref_store_maintenance", "One row per project git ref store on this machine whose prune choice the operator made, either confirmed or opted_out; a store with no row follows the default prune policy; written by the VCS maintenance pass when the operator confirms or opts out of pruning.").secs(),
            t("ref_store_samples", "One row per measure, prune or compact pass over a project's shared Git ref store on this machine, with packed size, loose refs and what the pass removed; written by the VCS maintenance pass after each census, prune or compaction.").secs(),
            t("replay_comparisons", "One row per measured replay comparison for a branch, saying whether its base-advance replay before and after a change was unchanged, changed or unreadable, with the commits and the reason; written by the base-advance replay comparison recorder for each measurement."),
            t("search_reads", "One row per ranked search read, with its scope, blended, lexical or web mode, per-phase timings, the query as searched, its filters and the number of results kept; written by the search read recorder for each search and shown as a kept search at cairn://searches/ID.").ms().rows("cairn://searches/ID"),
            t("outbound_calls", "One row per outbound call to a web search provider, automatic or explicit, with its outcome, result count and duration, linked to the search read that asked; written by the search read recorder as each web search call completes.").ms(),
            t("search_results", "One row per result a kept search returned, in rank order, with its address, kind, and when the searching run first opened it (a negative rank is a place in the section after the records); written by the search read recorder when a search is stored and when a result is opened.").ms().rows("cairn://searches/ID"),
            t("search_id_watermark", "One row, kept for the install's life, holding the highest search id ever reserved so that a published search address is never minted again; written by the search read recorder when it reserves a block of ids."),
            t("replay_cost_samples", "One row per branch replay preparation that reached detached computation, with its coordinate, phase timings, budget class, host and outcome as versioned evidence, newest kept per project; written by the base-advance replay cost recorder.").secs(),
            t("replay_timeout_blockers", "One row per explicit branch replay that exhausted its compute budget at one exact store, branch, head, base, mode and engine version, which refuses an identical attempt before computing; written by the base-advance replay cost recorder when such a replay times out.").secs(),
            t("request_attempt_carries", "One row per carry of an acceptance that never reached a machine into a child attempt, linking parent, child and the root authorization event; written by the request store (carry_attempt in cairn-db storage/requests.rs) when a runner carries it forward.").secs(),
            t("request_attempt_members", "One row per request that an acceptance attempt covers, with its contributions frozen at acceptance; written by the request store (accept_conn_with_claim in cairn-db storage/requests.rs) when an operator accepts a request, and immutable afterwards."),
            t("request_attempts", "One row per attempt to fulfil a request cohort after operator acceptance, with state (accepted, acting, done, failed), claim, outcome and report; written by the request store (accept_conn_with_claim, claim_request, mark_attempt_granted, carry_attempt) as the attempt moves.").secs().units(&[("granted_at", TimeUnit::Milliseconds)]).rows("cairn://requests/N"),
            t("request_chains", "One row per request whose verified Done report lands a commit and whose act names a follow-up kind, recording the chained child request for that commit and its state; written by the request store (record_chain, settle_chain).").secs(),
            t("request_cohort_members", "One row per request in a request cohort, joining each request to the cohort that is shown as one operator card; written by the request store (file_conn) when a request is filed into a cohort."),
            t("request_cohorts", "One row per operator request cohort, the single card shared by co-requested requests, with kind, state (open, accepted, acting, done, failed, declined, withdrawn) and revision; written by the request store (file_conn, recompute, accept_conn_with_claim) when requests are filed or change state.").secs(),
            t("request_facts", "One row per versioned snapshot of a request cohort's observed facts, with schema version and observed time; written by the request store (refresh_facts) when facts are observed, and immutable once an acceptance cites that version.").secs(),
            t("request_outbox", "One row per pending delivery of an operator request event (changed, wake, reference, dispatch, chain), kept until delivered_at is set; written by the request store (enqueue) and drained by the operator request delivery loop (operator_requests/delivery.rs drain_once).").secs(),
            t("request_waiting", "One row per URI that a request contribution is waiting on, so the request card can point at what it is blocked by; written by the request store (file_conn) when a contribution is filed with waits."),
            t("resolution_cleanups", "One row per resolved issue or cancelled turn still owing cleanup of held resources or unanswered calls, with its resolution (merged or closed) and settlement marks; written by execution/resolution_cleanups.rs and a turn trigger when a resolution is recorded.").secs(),
            t("resource_surfacings", "One row per resource recommended in a related section of a cairn:// read, with its rank, similarity, and the time the session later read it; nothing writes it any more.").time(TimeUnit::Unwritten),
            t("response_invocations", "One row per invocation of a response definition, recording its rendered prompt, caller, status (ok or failed), output or error, model, backend, latency, tokens and cost; written by the response invoker (cairn-core responses/mod.rs) when a call finishes.").ms(),
            t("route_decision_feedback_cursor", "One row (id 1) holding the fact-log position that the route decision feedback sweep has settled through, so no example is swept twice; written by cairn-db storage/route_feedback.rs (record_swept) after each sweep."),
            t("run_activity_minutes", "One row per run per UTC minute in which the run emitted model output (an assistant event), which analytics counts as agent time; written by the run_activity_after_event_insert trigger on every assistant event insert.").secs(),
            t("run_batch_adopted_outcomes", "One row per run batch result that an executor reported after a runner restart, moved from received to publishing, published and delivered so each batch settles once; written by runs/batches/adopted.rs (adopt, drive_row, record_settlement, deliver)."),
            t("run_batch_detached", "One row per run batch that outlived its call without suspending, from its handle through its verdict, output and commit to its result notice; written by runs/batches/detached.rs when the call answers with a handle and when the batch settles or is lost.").rows("cairn://p/PROJECT/N/E/NODE/batches/ID"),
            t("run_batch_payloads", "One row per run batch's resolved payload (items and options, never commit_msg or conflict-marker reasons), kept so a recorded batch can be re-run with run from; written by runs/batches/ledger.rs (insert) at batch receipt."),
            t("run_batch_requests", "One row per run batch request, written at receipt and filled in with what the batch became, where it ran and how it ended (answered, resumed, detached, refused, cancelled or dropped); written by runs/batches/ledger.rs across the batch's life.").rows("cairn://p/PROJECT/requests/ID"),
            t("run_queue", "One row per issue execution in a runner's ordered run queue, running ones included, with rank, parked state, seat, demand and pacing note; written by execution/queue.rs, placement/store.rs and pacing.rs when the queue is planned or an entry changes.").secs(),
            t("runs", "One row per agent run inside a job's session, with status, start, handshake and exit times, exit reason and start mode; written by execution/jobs/persistence.rs (insert_child_job_session_run) when a session starts and updated as the run status changes.").secs(),
            t("runtime_admission_cursors", "One row per workspace and resource lane holding the urgent-streak counter that keeps ordinary launches from being starved by urgent ones; written by cairn-db storage/runtime_admission.rs (lease_next_admission_within) when an admission lease is decided."),
            t("runtime_admission_host_guard", "One row per host, holding a process-lease counter that every runtime admission spawn increments so that concurrent leases conflict on it; written by cairn-db storage/runtime_admission.rs (guard_host_spawn) on each spawn."),
            t("runtime_admission_requests", "One row per runtime admission request for a process launch, with resource lane, claim, state (queued, leased, starting, active, released, cancelled, failed), lease owner and expiry; written by cairn-db storage/runtime_admission.rs as launches queue and lease.").secs(),
            t("search_backfills", "One row per search backfill step, which queues every row of one source table into the search outbox so existing rows get indexed; written by the search index backfill (enqueue_step, complete_all) as a step starts and completes.").secs(),
            t("search_outbox", "One row per queued search index change, an upsert or delete of one document from a source table; written by SQL triggers on source tables and by cairn-core and cairn-db enqueue paths, and marked applied once indexed.").secs(),
            t("search_source_cursors", "One row per search source and project, holding the stamp the source last recorded for that project; written by the search sources (set_cursor) and the search index (write_external, forget_unloaded_sources) as sources index.").secs(),
            t("service_schedules", "One row per scheduled project service method, keyed by project, owner thread, service and entry, with its interval, anchor, last fire, last run, status and failure count; written by cairn-fleet schedule sync, claim, settle and notice-window updates.").secs(),
            t("session_positions", "One row per agent session's embedding position, a float32 vector in one embedding space with its model and dimensions; written by cairn-core embeddings when a session position is set and purged when the space changes.").secs(),
            t("session_skyline_watermarks", "One row per session holding the change counters the skyline view checks to see whether its events or vibes changed, plus the newest run and event edge; written by cairn-db skyline watermarks as events are recorded.").secs(),
            t("sessions", "One row per agent session, the backend conversation a job runs through, with its status, backend, sequence, account and host; written by job launch (insert_session_conn) and closed by the lifecycle stop path (revoke_for_resolution).").secs(),
            t("skill_prompt_sharing_state", "One row, id 1, tracking the skill prompt sharing pass: its row cursor, how many prompts it rewrote, and when it completed; written by cairn-db skill prompts as the pass advances and completes.").secs(),
            t("skyline_vibe_mutations", "One row per vibe annotation on a session event, stamped with the session's vibe revision when it was counted; written by cairn-db skyline watermarks (record_vibe_change) when a vibe is recorded."),
            t("storage_census", "One row per storage census sample, recording when it was taken, how long it took, the slowest read, payload and file bytes, and a report; written by cairn-db storage census (record) on each sample.").secs(),
            t("storage_settings_events", "One row per change to the backend or backup storage settings, journalled with its from and to descriptors, actor, verification and outcome; written by cairn-core storage settings (record, settle) and immutable once settled.").ms(),
            t("subscription_periods", "One row per span an account held a subscription plan, open while ended_at is null; written by cairn-analytics subscriptions (reconcile_periods) as held plans start, change or end, and seeded by drain inputs.").secs(),
            t("task_parks", "One row per park of a delegated task, recording the turn it stopped on, its cause and reason, and when the waiting parent was told and the report delivered; written by delegation operator_park (record_park, claim_park_report).").secs(),
            t("task_stops", "One row per stopped task job, recording who stopped it, whether that was the operator, the reason, and when; written by delegation spawner_stop (stop_task) when a task is stopped.").secs(),
            t("tenet_ruling_imports", "One row per thread whose tenet rulings were imported into a project, with the import time; written by cairn-core tenet ruling import (write_project) when a project's rulings are brought in.").secs(),
            t("thread_address_aliases", "One row per former or alternate address of a thread (renamed, moved or migrated number) that still resolves to it; written by cairn-core thread aliases (record_conn) when a thread is renamed or moved.").secs(),
            t("thread_compaction_marks", "One row per finished child issue of a thread job waiting to be folded into its next compaction generation; written by cairn-core thread compaction (mark_child_terminal) and consumed by persist_generation.").secs(),
            t("thread_compactions", "One row per composed compaction generation of a thread job, recording its source session, byte sizes, trigger (expiry, ratio or manual) and creation time; written by cairn-core thread compaction (persist_generation).").secs(),
            t("thread_db_grants", "One row per grant letting a thread use an issue's database tables, recording the tables, granter, and when it was granted, revoked or lapsed; written by cairn-core db_grants (grant, revoke, lapse_for_issue).").secs(),
            t("thread_era_children", "One row per child issue listed under an era of a thread job, with its title, address and final status; written by cairn-core thread compaction (persist_generation) when a generation is composed."),
            t("thread_moves", "One row per move of a thread to a new parent or home, recording old and new home, actor, when it happened and when its notices were delivered; written by cairn-core thread moves (move_conn, deliver_move_notices).").secs(),
            t("thread_read_positions", "One row per thread recording the highest event the operator has been shown and the unread count; written by cairn-db stored status (thread_event_inserted, thread_event_deleting) as events arrive or are deleted.").secs(),
            t("thread_services", "One row per stored version of a service a thread owns, with its name, version, data, source hash and the job that wrote it; written by cairn-core project services thread store (write_conn) and removed by cairn-fleet project service rows.").secs().rows("cairn://p/PROJECT/THREAD/services/NAME"),
            t("thread_tools", "One row per scoped tool definition owned by a thread, a named tool definition its agents can run; written by cairn-db scoped tools (create, patch, delete) for a thread owner.").rows("cairn://p/PROJECT/THREAD/tools/NAME"),
            t("node_tools", "One row per scoped tool definition owned by a node job, a named tool definition for that job; written by cairn-db scoped tools (create, patch, delete) for a node owner.").rows("cairn://p/PROJECT/N/E/NODE/tools/NAME"),
            t("token_forecast_calibrations", "One row per token forecast refit, with its fit and shift windows, score bins and status (active, superseded or rejected); written by the token forecast store (record_refit) when a refit is accepted or rejected.").secs().units(&[("as_of", TimeUnit::Seconds), ("table_from", TimeUnit::Seconds), ("table_to", TimeUnit::Seconds), ("shift_from", TimeUnit::Seconds), ("shift_to", TimeUnit::Seconds)]),
            t("token_forecast_labels", "One row per issue labelled for the token forecast, per answerer and question version, with the effort, scope and score answered and the cost of the labelling call; written by the token forecast store (upsert_label) when an issue is labelled at filing or by backfill.").secs(),
            t("token_forecast_spend", "One row per token forecast spend reservation for labelling an issue, holding the reserved and later settled US dollar amount; written by the token forecast store (reserve_spend, settle_spend) when a labelling call is reserved and when it settles.").secs(),
            t("token_rollup", "One row per UTC hour, run, session, model, backend and agent config of token usage, with billable token sums and metered cost; a derived cache written by the analytics token rollup fold when a run's events are folded.").secs(),
            t("token_rollup_runs", "One row per run whose events the token rollup has folded, recording the latest event time folded for that run; written by the analytics token rollup fold (fold_chunk) each time a run's events are folded.").secs().units(&[("processed_through", TimeUnit::Seconds)]),
            t("tool_analytics_hourly", "One row per UTC hour, project, run, session and tool target of tool call counts, error counts and durations; written by SQL triggers on tool_invocations when a tool call is inserted and when its result arrives.").secs(),
            t("tool_invocation_runs", "One row per run, recording the latest event time whose tool calls have been extracted into tool_invocations; written by the analytics tool backfill (upsert_run_invocations) as each run is processed.").secs().units(&[("processed_through", TimeUnit::Seconds)]),
            t("tool_invocations", "One row per tool call in an assistant event, with its verb, tool name, target scheme and path, and whether its result was an error; written by the analytics tool backfill and by the tool result update when the call's result arrives.").secs(),
            t("trigger_accumulator_state", "One row per recipe trigger group and scope that is collecting events before its recipe fires, holding the collected events and their seen event ids; written by the accumulator (try_accumulate) as trigger events arrive for a recipe.").secs(),
            t("turn_end_tails_owed", "One row per turn whose end-of-turn tail work is still owed, keyed by turn with its job and run; written by the turn-end tail runner (record_owed) when a tail is owed and deleted (delete_owed) once it has run."),
            t("turns", "One row per turn, a single agent or workflow step within a job's session, with its sequence, state (pending, running, complete or interrupted) and start and end reasons; written by the job lifecycle and cairn-workflow when a turn is created, started or ended.").secs(),
            t("fork_landing_upstreams", "One row per fork commit recorded as already landed upstream, with the upstream commit, the method that matched it (record, patch_id, combined_patch_id or manual) and any clearance; written by the fork ledger when a landing is marked or a manual mark is cleared."),
            t("upstream_contribution_acts", "One row per act request on an upstream pull request (adopt, update, open or comment), with the old and new head, the outcome and the credential used; written by the upstream contribution store when an act is recorded or settled."),
            t("upstream_contribution_activity", "One row per review, review comment or issue comment seen on an upstream pull request, with its author, excerpt and delivery state; written by the upstream contribution store (record_activity) when a refresh observes new activity.").text(),
            t("upstream_contribution_drafts", "One row per upstream contribution draft, the agent-written title and body of the pull request for an open request; written by the upstream contribution open path (record_draft) when the agent drafts the pull request text.").secs(),
            t("upstream_contribution_field_supplies", "One row per operator supply of the fields for an upstream pull request open request (operator, appearance, verification and field values); immutable and never deleted; written when the operator supplies the fields.").secs(),
            t("upstream_contribution_fork_pushes", "One row per fork commit that an upstream open request intends to push, pushes or releases on the fork head branch, with its execution and create attempt; written by the upstream contribution open path as each push is intended, completed and released."),
            t("upstream_contribution_settlements", "One row per round of an upstream pull request that reached merged or closed, with the held and applied state and whether the filer was told; written by the upstream contribution store as the round's merge state is observed, held and applied.").text(),
            t("upstream_contribution_sources", "One row per fork commit that a contribution's pull request covers, with the issue it came from and whether that issue is merged or closed; written by the fork ledger when a contribution's sources are recorded and their issues are referenced."),
            t("upstream_contribution_stack_choices", "One row per upstream open request, recording whether it stacks on the previous contribution or waits for it, and when its replay was released; written by the upstream contribution open path when the stacking choice is recorded, replay is released or the choice is cleared."),
            t("upstream_contributions", "One row per pull request on an upstream project that Cairn imported or opened, with its head, base, state (draft, open, merged or closed), filing issue, claim and merged SHA; written by the upstream contribution store as pull requests are imported, claimed and observed.").text(),
            t("upstream_ledger_coverage", "One row per compared range, a fork landing commit or a contribution base..head range, that the upstream ledger scan has already covered, so later scans skip it; written by the fork ledger when a scan advances its cursor."),
            t("upstream_ledger_cursors", "One row per project, the upstream branch and fork-side commit the upstream ledger last scanned through, with the scan time; written by the fork ledger (advance_cursor) at the end of each scan."),
            t("upstream_sync_episodes", "One row per upstream sync episode, an open stretch in which a project's fork could not merge its upstream cleanly (conflicted, unrelated, policy or failed), with the tips compared and any issue filed; written by the upstream merge sync when a sync is blocked and when the episode closes.").secs(),
            t("vibe_axes", "One row per embedding model and dimension count, holding the learned vibe axes (the axis set as JSON and the class counts) used to score runs; written by the vibe axis recompute when a recompute stores its axes.").secs(),
            t("vibe_axis_samples", "One row per event drawn as a sample for an in-progress vibe axis recompute of the active model, with its run progress, distance to the previous error and embedding once computed; written by the vibe recompute when samples are drawn and deleted once the axes are stored."),
            t("watchdog_give_up_notices", "One row per watchdog give-up on a provider turn, keyed by run, session, provider turn and generation, recording the settlement and when the filer was told; written by the watchdog notice path when the watchdog gives up on a turn and when the notice is marked ready.").secs(),
            t("workspace_config_cadence", "One row per project, the code and config SHAs last reconciled for main-branch checks, plus any pending config target and its lanes; written by the checks main config publication when default-branch config is published, prepared, settled or acknowledged."),
            t("workspace_config_cadence_passes", "One row per project and code and config SHA pair that a main-branch config check pass has covered, with the pair it followed; written by the checks main config publication when a pass is recorded."),
            t("workspaces", "One row per workspace, the top-level container for projects, threads and workspace defaults such as default model and branch prefix; written by the default workspace seed migration when a database is created.").secs(),
            t("write_replay_ledger", "One row per write tool call in a run, keyed by run and tool use, holding the report returned for it so a replayed call returns the same answer rather than applying again; written by the write replay ledger when a write call is claimed, recorded and finalized.").ms(),
        ],
    ),
];

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::models::SearchContentType;
    use cairn_core_base::storage::{LocalDb, RowExt, ThreadRowSource};

    const DOC: &str = include_str!("../../../../../docs/search.md");

    async fn schema_names(db: &LocalDb, kind: &str) -> Vec<(String, String)> {
        db.query_all(
            "SELECT name, tbl_name FROM sqlite_master WHERE type = ?1 \
             AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso%'",
            (kind.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
    }

    #[derive(Debug, Default, PartialEq)]
    struct CatalogAudit {
        unclassified: Vec<String>,
        stale: Vec<String>,
        duplicated: Vec<String>,
    }

    fn audit(catalog: &[CatalogGroup], tables: &BTreeSet<String>) -> CatalogAudit {
        let mut seen: BTreeMap<&str, usize> = BTreeMap::new();
        for group in catalog {
            for table in group.tables {
                *seen.entry(table.name).or_default() += 1;
            }
        }
        for table in tables {
            for family in catalog.iter().filter_map(|group| group.table_family) {
                if family(table) {
                    *seen.entry(table).or_default() += 1;
                }
            }
        }
        CatalogAudit {
            unclassified: tables
                .iter()
                .filter(|table| !seen.contains_key(table.as_str()))
                .cloned()
                .collect(),
            stale: seen
                .keys()
                .filter(|table| !tables.contains(**table))
                .map(|table| table.to_string())
                .collect(),
            duplicated: seen
                .iter()
                .filter(|(_, count)| **count > 1)
                .map(|(table, _)| table.to_string())
                .collect(),
        }
    }

    async fn tables(db: &LocalDb) -> BTreeSet<String> {
        schema_names(db, "table")
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }

    #[tokio::test]
    async fn every_table_is_classified_once() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog.db").await;
        assert_eq!(
            audit(SEARCH_CATALOG, &tables(&db).await),
            CatalogAudit::default(),
            "every table needs exactly one SEARCH_CATALOG entry (search/catalog.rs) and a \
             row in docs/search.md, and every entry must name a real table"
        );
    }

    #[tokio::test]
    async fn an_unclassified_table_fails_the_audit() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog-injected.db").await;
        db.execute_script(include_str!(
            "../../../cairn-db/src/storage/reclaim/thread_namespace_fixture.sql"
        ))
        .await
        .unwrap();
        db.execute_script("CREATE TABLE injected_unclassified (id INTEGER PRIMARY KEY)")
            .await
            .unwrap();
        let mut catalog = SEARCH_CATALOG.to_vec();
        catalog.push(never(
            "Everything else",
            Reason::Bookkeeping,
            const { &[t("injected_stale", "One row per nothing.")] },
        ));
        let tables = tables(&db).await;
        assert!(tables.contains("thread_obj_1"));
        let audit = audit(&catalog, &tables);
        assert_eq!(audit.unclassified, ["injected_unclassified"]);
        assert!(audit.duplicated.is_empty());
        assert_eq!(audit.stale, ["injected_stale"]);
    }

    async fn description_problems(catalog: &[CatalogGroup], db: &LocalDb) -> Vec<String> {
        let mut problems = Vec::new();
        for table in catalog.iter().flat_map(|group| group.tables) {
            let columns = db
                .query_all(
                    format!("SELECT name FROM pragma_table_info('{}')", table.name),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            let mut problem = |what: String| problems.push(format!("{}: {what}", table.name));
            if table.about.trim().is_empty() || !table.about.ends_with('.') {
                problem("no sentence".to_string());
            }
            let ambiguous: Vec<&String> = columns
                .iter()
                .filter(|column| is_ambiguous_time(column))
                .collect();
            for column in &ambiguous {
                if table.unit_of(column).is_none() {
                    problem(format!("{column} has no time unit"));
                }
            }
            if table.time.is_some() && ambiguous.is_empty() {
                problem("a time unit but no time column that needs one".to_string());
            }
            for (column, unit) in table.units {
                if !columns.iter().any(|name| name == column) {
                    problem(format!("{column} has a unit but is not a column"));
                }
                if table.time == Some(*unit) && is_ambiguous_time(column) {
                    problem(format!("{column} repeats the table's unit"));
                }
            }
        }
        problems
    }

    #[tokio::test]
    async fn every_table_has_a_sentence_and_a_unit_for_each_unclear_time_column() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog-described.db").await;
        let problems = description_problems(SEARCH_CATALOG, &db).await;
        assert!(
            problems.is_empty(),
            "describe each table in SEARCH_CATALOG (search/catalog.rs) from its migration and \
             the code that writes it:\n{}",
            problems.join("\n")
        );

        db.execute_script("CREATE TABLE injected (id TEXT PRIMARY KEY, seen_at INTEGER)")
            .await
            .unwrap();
        let injected = [never(
            "Everything else",
            Reason::Secret,
            const { &[t("injected", " ").units(&[("gone_at", TimeUnit::Seconds)])] },
        )];
        assert_eq!(
            description_problems(&injected, &db).await,
            [
                "injected: no sentence",
                "injected: seen_at has no time unit",
                "injected: gone_at has a unit but is not a column",
            ]
        );
    }

    #[test]
    fn every_row_address_parses_once_its_placeholders_are_filled() {
        for table in SEARCH_CATALOG.iter().flat_map(|group| group.tables) {
            let Some(template) = table.rows else {
                continue;
            };
            let filled = template
                .strip_prefix("cairn://")
                .unwrap()
                .split('/')
                .map(|segment| match segment {
                    "PROJECT" => "cairn",
                    "N" | "E" | "SEQ" | "ID" => "7",
                    "THREAD" | "NODE" | "TASK" | "NAME" | "SLUG" | "KEY" => "sample",
                    literal => literal,
                })
                .collect::<Vec<_>>()
                .join("/");
            assert!(
                cairn_uri::parse_uri(&format!("cairn://{filled}"))
                    .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
                    .is_some(),
                "{}: {template}",
                table.name
            );
        }
    }

    #[tokio::test]
    async fn search_triggers_and_indexed_tables_agree() {
        let db = cairn_core_base::storage::migrated_test_db("search-catalog-triggers.db").await;
        let triggered: BTreeSet<String> = schema_names(&db, "trigger")
            .await
            .into_iter()
            .filter(|(name, _)| name.starts_with("search_"))
            .map(|(_, table)| table)
            .collect();
        let indexed: BTreeSet<String> = SEARCH_CATALOG
            .iter()
            .filter(|group| matches!(group.coverage, Coverage::Indexed { .. }))
            .flat_map(|group| group.tables.iter().map(|table| table.name.to_string()))
            .collect();
        assert_eq!(
            triggered, indexed,
            "a table with search_* triggers is classified Indexed, and an Indexed table \
             has search_* triggers"
        );
        for group in SEARCH_CATALOG {
            if let Coverage::Within { parent, .. } = group.coverage {
                assert!(indexed.contains(parent), "{parent} is indexed");
            }
        }
    }

    #[test]
    fn indexed_kinds_and_public_kinds_agree() {
        let public: BTreeSet<&str> = SearchContentType::ALL
            .iter()
            .map(|content_type| content_type.public_kind())
            .collect();
        let mut covered: BTreeSet<&str> = SEARCH_CATALOG
            .iter()
            .filter_map(|group| match group.coverage {
                Coverage::Indexed { kind } | Coverage::Within { kind, .. } => Some(kind),
                _ => None,
            })
            .collect();
        for kind in &covered {
            assert!(public.contains(kind), "{kind} is a public kind");
        }
        covered.insert("thread_row");
        covered.extend(
            SearchContentType::ALL
                .iter()
                .filter(|content_type| content_type.is_external())
                .map(|content_type| content_type.public_kind()),
        );
        assert_eq!(covered, public);
    }

    #[test]
    fn every_class_has_its_row_in_the_catalog_document() {
        let mut classes: Vec<&str> = SEARCH_CATALOG.iter().map(|group| group.class).collect();
        classes.push(THREAD_DATABASE_ROWS);
        let missing: Vec<&str> = classes
            .into_iter()
            .filter(|class| !DOC.contains(&format!("| {class} |")))
            .collect();
        assert!(
            missing.is_empty(),
            "docs/search.md has no table row for {missing:?}"
        );
    }

    #[tokio::test]
    async fn thread_databases_yield_rows_only_for_addressable_tables() {
        let dir = tempfile::tempdir().unwrap();
        let thread_id = "search-catalog-thread";
        let path = dir.path().join("thread.db");
        cairn_core_base::threads::store::use_test_path(thread_id, path.clone());
        let store = cairn_core_base::threads::store::open_path(path)
            .await
            .unwrap();
        store
            .execute_script(
                "CREATE TABLE pairs (a TEXT NOT NULL, b TEXT NOT NULL, note TEXT,
                                     PRIMARY KEY (a, b));
                 INSERT INTO pairs VALUES ('x', 'y', 'no single-column key');",
            )
            .await
            .unwrap();
        let source = crate::threads::search_rows::ThreadStoreRows;
        let tables = source.tables(thread_id).await.unwrap();
        for starter in ["intent", "journal", "headlines"] {
            assert!(tables.iter().any(|table| table == starter), "{tables:?}");
        }
        assert!(!tables.iter().any(|table| table == "pairs"), "{tables:?}");
        assert!(!source
            .rows(thread_id, "intent", None)
            .await
            .unwrap()
            .is_empty());
    }
}
