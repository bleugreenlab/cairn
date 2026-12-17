use cairn_db::turso::Value;

use crate::storage::{DbError, LocalDb, RowExt};

async fn sweep_channel_surfaces(
    conn: &cairn_db::storage::TrackedConnection,
    project_key: &str,
) -> Result<(), DbError> {
    for spec in CHANNEL_KEY_ADDRESSED {
        let sql = format!("DELETE FROM {} WHERE {}", spec.table, spec.sweep_where_sql);
        conn.execute(&sql, (project_key,))
            .await
            .map_err(|error| DbError::Internal(format!("sweeping {}: {error}", spec.table)))?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(super) struct KeyAddressedSpec {
    pub(super) table: &'static str,
    pub(super) sweep_where_sql: &'static str,
}

/// Channel and Discord ledger rows that name a project by key, or by a
/// `cairn://p/<key>/…` URI, rather than through a foreign key to `projects`.
/// The schema-derived sweep audit
/// (`sweep_manifest_covers_every_table_referencing_projects`) finds the
/// `project_key` ones by that column, but a URI column is invisible to it by
/// construction, which is how they survived project deletion;
/// `channel_key_manifest_lists_uri_addressed_tables_explicitly` names those.
/// They are swept in the same write transaction as the project's rows.
///
/// Each predicate binds `?1` to the canonical lowercase project key.
pub(super) const CHANNEL_KEY_ADDRESSED: &[KeyAddressedSpec] = &[
    KeyAddressedSpec {
        table: "channel_state_card",
        sweep_where_sql: "project_key = ?1",
    },
    // Decision-route labels belong to the project their events name.
    KeyAddressedSpec {
        table: "route_decision_feedback",
        sweep_where_sql: "project_key = ?1",
    },
    KeyAddressedSpec {
        table: "channel_conversation_binding",
        sweep_where_sql: "target_uri = 'cairn://p/' || ?1 OR substr(target_uri, 1, length(?1) + 11) = 'cairn://p/' || ?1 || '/'",
    },
    // An admitted inbound message records the target it was delivered into:
    // a thread, an issue, or (for unaddressed ambient text) the project root.
    KeyAddressedSpec {
        table: "channel_inbound",
        sweep_where_sql: "target_uri = 'cairn://p/' || ?1 OR substr(target_uri, 1, length(?1) + 11) = 'cairn://p/' || ?1 || '/'",
    },
    // `ensure_issue_surface` builds category → thread_channel/unmanaged_home →
    // issue_thread, and the category also parents the ambient_home channel.
    // Delete one level at a time because `parent_surface_id` is a
    // self-reference without an ON DELETE action and row order is unspecified.
    KeyAddressedSpec {
        table: "discord_surface",
        sweep_where_sql: "project_key = ?1 AND surface_kind = 'issue_thread'",
    },
    KeyAddressedSpec {
        table: "discord_surface",
        sweep_where_sql: "project_key = ?1 AND surface_kind IN ('thread_channel','unmanaged_home','ambient_home')",
    },
    KeyAddressedSpec {
        table: "discord_surface",
        sweep_where_sql: "project_key = ?1",
    },
    // The operator's trust in the project's library definitions. Trust is per
    // checkout on this install, so a deleted project leaves none of it behind
    // and an export carries none of it along.
    KeyAddressedSpec {
        table: "project_library_trust",
        sweep_where_sql: "lower(project_key) = ?1",
    },
];

/// An id set that owned rows are addressed through by subquery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum OwnerSet {
    Threads,
    Jobs,
    Runs,
    Turns,
    Sessions,
    Prompts,
    PermissionRequests,
}

impl OwnerSet {
    pub(super) const fn table(self) -> &'static str {
        match self {
            OwnerSet::Threads => "threads",
            OwnerSet::Jobs => "jobs",
            OwnerSet::Runs => "runs",
            OwnerSet::Turns => "turns",
            OwnerSet::Sessions => "sessions",
            OwnerSet::Prompts => "prompts",
            OwnerSet::PermissionRequests => "permission_requests",
        }
    }

    /// The manifest's own answer to "which of this table's rows belong to the
    /// project". Reusing the shared entry's predicate keeps the id sets and the
    /// shared sweep from ever disagreeing about what the project owns.
    pub(super) fn select_ids_sql(self) -> String {
        let spec = COPY_ORDER
            .iter()
            .find(|spec| spec.table == self.table())
            .expect("every OwnerSet names a COPY_ORDER table");
        format!("SELECT id FROM {} WHERE {}", self.table(), spec.where_sql())
    }
}

/// The marker an owner-addressed clause leaves for its id set.
const IDS_MARKER: &str = "{ids}";

/// One OR'd term of an owned entry's sweep predicate.
#[derive(Debug, Clone, Copy)]
pub(super) struct OwnerClause {
    /// The id set this term addresses rows through, or `None` for a term that
    /// names the project directly and binds `?1`.
    owner: Option<OwnerSet>,
    /// SQL containing exactly one [`IDS_MARKER`] when `owner` is `Some`.
    sql: &'static str,
}

/// How an entry selects the rows a project owns.
#[derive(Debug, Clone, Copy)]
pub(super) enum SweepPredicate {
    /// Binds `?1` = the project id and may subquery any table.
    Direct(&'static str),
    /// OR'd clauses, each addressed through one [`OwnerSet`] and expanded to a
    /// subquery over that set's own `COPY_ORDER` predicate, so an entry
    /// reached through `threads`, `jobs`, `runs`, `sessions`, `prompts` or
    /// `permission_requests` cannot disagree with the sweep of that table.
    Owned(&'static [OwnerClause]),
}

#[derive(Debug, Clone)]
pub(super) struct TableCopySpec {
    pub(super) table: &'static str,
    pub(super) sweep: SweepPredicate,
}

/// The jobs a project owns: its own, and any job reached through one of its
/// issues or executions, all of which the project's deletion cascades to.
macro_rules! project_jobs_where {
    () => {
        "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"
    };
}

/// The runs a project owns: every run a cascade from the project, its issues,
/// or its jobs would remove. The run's children (turns, events, vibes, read
/// tokens, prompts) are selected through this one set, so no run leaves by a
/// cascade that drops children the manifest never copied or counted.
macro_rules! project_runs {
    () => {
        concat!(
            "SELECT id FROM runs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE ",
            project_jobs_where!(),
            ")"
        )
    };
}

const PROJECT_EVENTS_WHERE: &str = concat!("run_id IN (", project_runs!(), ")");

// One ownership manifest serves project deletion and project export
// (`super::export`, which reads each entry's sweep predicate as the answer to
// "which of this table's rows does the project own"). Entries are
// parent-before-child so export can walk forward and deletion can walk in
// reverse. Whether an entry is exported is decided by the export's own
// `EXPORT_EXCLUDED` list, not here.
pub(super) const COPY_ORDER: &[TableCopySpec] = &[
    spec("projects", "id = ?1"),
    spec("labels", "1 = 0"),
    spec("run_queue", "project_id = ?1"),
    spec("queue_position_locks", "project_id = ?1"),
    spec("queue_placement_jobs", "project_id = ?1"),
    spec("queue_overrides", "project_id = ?1"),
    spec("queue_comparisons", "project_id = ?1"),
    spec("queue_placements", "project_id = ?1"),
    // The run queue's observation ledgers. Their parent `queue_decisions` names
    // no project and outlives this sweep, so they key the project directly.
    spec("queue_seat_losses", "project_id = ?1"),
    spec("queue_thread_pressure", "project_id = ?1"),
    spec("queue_unseated_wakes", "project_id = ?1"),
    spec("queue_turn_stop_outbox", "project_id = ?1"),
    spec("queue_turn_stops", "project_id = ?1"),
    spec("action_configs", "project_id = ?1"),
    spec("skill_configs", "project_id = ?1"),
    spec("threads", "project_id = ?1"),
    // A bucket's keys, and its children's keys to it, are RESTRICT: the
    // reverse walk deletes uploads and objects, then buckets, then threads.
    // The install-scoped `bucket_blobs` is no project's and stays for bucket
    // GC.
    owned("buckets", &[direct("project_id = ?1"), owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    spec("bucket_objects", "bucket_id IN (SELECT id FROM buckets WHERE project_id = ?1 OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1))"),
    spec("bucket_uploads", "bucket_id IN (SELECT id FROM buckets WHERE project_id = ?1 OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1))"),
    owned("thread_intent", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("thread_journal", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("thread_headlines", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("thread_grant_writes", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("thread_objects", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    spec("search_source_cursors", "project_id = ?1"),
    spec("tenets", "project_id = ?1"),
    spec("tenet_supersessions", "project_id = ?1"),
    spec("tenet_revisions", "project_id = ?1"),
    spec("tenet_ruling_imports", "project_id = ?1"),
    spec("tenet_evidence_events", "project_id = ?1"),
    spec("tenet_evidence", "project_id = ?1"),
    // After threads: a metric names its owner thread (SET NULL on delete).
    spec("metrics", "project_id = ?1"),
    spec("metric_readings", "metric_id IN (SELECT id FROM metrics WHERE project_id = ?1)"),
    spec("metric_alert_events", "metric_id IN (SELECT id FROM metrics WHERE project_id = ?1)"),
    spec("upstream_contributions", "project_id = ?1"),
    spec(
        "upstream_contribution_acts",
        "contribution_id IN (SELECT id FROM upstream_contributions WHERE project_id = ?1)",
    ),
    spec(
        "upstream_contribution_settlements",
        "contribution_id IN (SELECT id FROM upstream_contributions WHERE project_id = ?1)",
    ),
    spec(
        "upstream_contribution_activity",
        "contribution_id IN (SELECT id FROM upstream_contributions WHERE project_id = ?1)",
    ),
    spec(
        "upstream_contribution_sources",
        "contribution_id IN (SELECT id FROM upstream_contributions WHERE project_id = ?1)",
    ),
    spec("fork_landing_upstreams", "project_id = ?1"),
    spec("upstream_ledger_cursors", "project_id = ?1"),
    spec("upstream_ledger_coverage", "project_id = ?1"),
    owned("thread_read_positions", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("headline_read_cursors", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("thread_address_aliases", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("thread_moves", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned(
        "parent_headline_cursors",
        &[owner(OwnerSet::Threads, "child_thread_id IN {ids}")],
    ),
    owned("thread_services", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("wake_schedules", &[owner(OwnerSet::Threads, "home_kind = 'thread' AND home_id IN {ids}")]),
    owned("wake_conditions", &[owner(OwnerSet::Threads, "home_kind = 'thread' AND home_id IN {ids}")]),
    spec("camps", "project_id = ?1"),
    spec("issues", "project_id = ?1"),
    // After issues, metrics and threads: a criterion names its issue, its
    // metric by name and its recipient thread.
    spec("issue_criteria", "project_id = ?1"),
    owned("thread_db_grants", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    spec("main_incident_budget", "project_id = ?1"),
    spec("main_incidents", "project_id = ?1"),
    spec("main_incident_fixes", "project_id = ?1"),
    spec("main_incident_evidence", "project_id = ?1"),
    // Merge queue: entries before the batches that name them, members and
    // lanes after their batches.
    spec("merge_queue_entries", "project_id = ?1"),
    spec("merge_queue_batches", "project_id = ?1"),
    spec("merge_queue_batch_members", "project_id = ?1"),
    spec("merge_queue_batch_lanes", "project_id = ?1"),
    spec("merge_queue_events", "project_id = ?1"),
    spec("merge_queue_outbox", "project_id = ?1"),
    spec("merge_queue_project_state", "project_id = ?1"),
    spec("merge_queue_incidents", "project_id = ?1"),
    spec("merge_queue_fixes", "project_id = ?1"),
    spec("executor_leases", "holder_project_id = ?1"),
    spec("image_refs", "project_id = ?1"),
    spec("attachments", "project_id = ?1 OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)"),
    spec(
        "comments",
        "issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)",
    ),
    spec("doc_references", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("issue_labels", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    // Both issues of a duplicate closure share the project, so the owner is
    // already copied.
    spec("issue_duplicate_resolutions", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("issue_filing_lookups", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("issue_filing_candidates", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("issue_workspaces", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("executions", "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("delegated_packets", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("condition_evaluations", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("execution_history", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("recipe_option_sets", "project_id = ?1"),
    spec("recipe_resolutions", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("execution_agent_edits", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("jobs", project_jobs_where!()),
    owned("feed_cursors", &[owner(OwnerSet::Threads, "(home_kind = 'thread' AND home_id IN {ids})"), owner(OwnerSet::Jobs, "(home_kind = 'job' AND home_id IN {ids})")]),
    spec("turn_end_check_attempts", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("check_compile_holds", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("replay_comparisons", "project_id = ?1"),
    spec("artifact_content", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1)) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("artifacts", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("job_artifact_inputs", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("artifact_reads", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("task_stops", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("task_parks", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("checkpoint_command_cache", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("checkpoint_runs", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("file_changes", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("job_browsers", "project_id = ?1 OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("job_repls", "project_id = ?1 OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("repl_exchanges", "project_id = ?1 OR repl_id IN (SELECT id FROM job_repls WHERE project_id = ?1 OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("job_terminals", "project_id = ?1 OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("runs", concat!("id IN (", project_runs!(), ")")),
    owned("codex_watchdog_leases", &[owner(OwnerSet::Runs, "run_id IN {ids}"), owner(OwnerSet::Runs, "successor_run_id IN {ids}")]),
    owned("codex_watchdog_lifecycle", &[owner(OwnerSet::Runs, "run_id IN {ids}"), owner(OwnerSet::Runs, "successor_run_id IN {ids}")]),
    owned("watchdog_give_up_notices", &[owner(OwnerSet::Runs, "run_id IN {ids}")]),
    spec("turns", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    owned("cut_resume_ledger", &[owner(OwnerSet::Turns, "turn_id IN {ids}")]),
    owned("cut_resume_pack_backfill", &[owner(OwnerSet::Turns, "turn_id IN {ids}"), owner(OwnerSet::Runs, "run_id IN {ids}")]),
    // Owed resolution cleanups travel with what they are owed for: an issue
    // entry with its issue, a calls entry with its turn.
    spec("resolution_cleanups", concat!("(kind = 'issue' AND subject_id IN (SELECT id FROM issues WHERE project_id = ?1)) OR (kind = 'calls' AND subject_id IN (SELECT id FROM turns WHERE run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")))")),
    spec("provider_limit_holds", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    // Swept through the counted seams in `sweep_project_rows`, which keep the
    // skyline watermarks exact in the transaction that removes the rows.
    spec("events", PROJECT_EVENTS_WHERE),
    spec("prompts", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    spec("permission_requests", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    // Messages to the operator before their delivery rows, which this sweep
    // reaches in reverse: a row of kind `operator` belongs to the project its
    // message does, whichever job sent it.
    spec("operator_messages", "project_id = ?1"),
    owned("channel_outbound", &[owner(OwnerSet::Jobs, "job_id IN {ids}"), direct("binding_ref IN (SELECT 'operator:' || id FROM operator_messages WHERE project_id = ?1)")]),
    // Terminal ask rows whose prompt has already been pruned are intentionally
    // unreachable here. They are inert; live ask rows retain either their
    // prompt or permission request and are swept through that owner.
    owned("channel_ask_resolution", &[owner(OwnerSet::Prompts, "action_ref IN {ids}"), owner(OwnerSet::PermissionRequests, "action_ref IN {ids}")]),
    owned("channel_ask_action", &[owner(OwnerSet::Prompts, "action_ref IN {ids}"), owner(OwnerSet::PermissionRequests, "action_ref IN {ids}")]),
    // `run_id` alone: both writers (the per-event seam and the run backfill in
    // cairn-analytics) take it from the event's own run, so an `event_id`
    // branch selects nothing more. It is not free to keep: Turso tests `IN
    // (subquery)` membership by scanning the list, and the project's event ids
    // are a list of hundreds of thousands checked once per invocation row.
    spec("tool_invocations", "run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("tool_invocation_runs", "run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("token_rollup", "project_id = ?1 OR run_id IN (SELECT id FROM runs WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("token_rollup_runs", "run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("message_streams", "run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("message_stream_chunks", "stream_id IN (SELECT id FROM message_streams WHERE run_id IN (SELECT id FROM runs WHERE project_id = ?1))"),
    spec("sessions", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR chat_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("run_batch_adopted_outcomes", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("run_batch_detached", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("agent_waits", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1) OR session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    // Cache revisions belong to this database's clock, so the cache is swept
    // but never exported. Its FK-free watermark and journal tables are not
    // swept at all (`SWEEP_EXCLUDED`): their tombstones must survive so a
    // later reuse of a session id cannot match an earlier watermark.
    spec("session_skyline_cache", "session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR chat_id IN (SELECT id FROM runs WHERE project_id = ?1))"),
    spec("resource_surfacings", "session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("execution_trigger_sources", "source_job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR triggered_execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("merge_requests", "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("pr_submissions", "merge_request_id IN (SELECT id FROM merge_requests WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("human_base_merge_policy_events", "project_id = ?1"),
    spec("merge_attempt_events", "project_id = ?1 OR merge_request_id IN (SELECT id FROM merge_requests WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("action_runs", "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1) OR parent_job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("pr_publish_attempts", "action_run_id IN (SELECT id FROM action_runs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1) OR parent_job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("pr_node_port_fires", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("wake_subscriptions", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR camp_id IN (SELECT id FROM camps WHERE project_id = ?1)"),
    spec("suppressed_wakes", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR subscription_id IN (SELECT id FROM wake_subscriptions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("todos", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("workflow_progress", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("attention_pushes", "recipient IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("delivery_receipts", "project_id = ?1 OR (recipient_kind = 'thread' AND recipient_id IN (SELECT id FROM threads WHERE project_id = ?1)) OR (recipient_kind = 'job' AND recipient_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("attention_read_cursors", "recipient IN (SELECT id FROM jobs WHERE project_id = ?1) OR source IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("event_read_tokens", concat!("event_id IN (SELECT id FROM events WHERE run_id IN (", project_runs!(), "))")),
    spec("event_vibes", concat!("event_id IN (SELECT id FROM events WHERE run_id IN (", project_runs!(), "))")),
    // A direct's recipients come before the message: deletion walks this list
    // in reverse, and the `messages` predicate finds a project's directs
    // through their recipient rows, so those rows must outlive the sweep of
    // `messages`. Neither table references the other, so copying recipients
    // first is safe.
    spec("message_recipients", "recipient_job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR recipient_run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec(
        "messages",
        "channel_id = ?1 OR channel_id IN (SELECT id FROM issues WHERE project_id = ?1) OR channel_id IN (SELECT id FROM threads WHERE project_id = ?1) OR sender_run_id IN (SELECT id FROM runs WHERE project_id = ?1) OR id IN (SELECT message_id FROM message_recipients WHERE recipient_job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR recipient_run_id IN (SELECT id FROM runs WHERE project_id = ?1))",
    ),
    spec("queued_messages", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("job_history_revisions", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("message_replacements", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("operator_deliveries", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("search_outbox", "source_id = ?1 OR source_id IN (SELECT id FROM issues WHERE project_id = ?1) OR source_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR source_id IN (SELECT id FROM runs WHERE project_id = ?1) OR source_id IN (SELECT id FROM events WHERE run_id IN (SELECT id FROM runs WHERE project_id = ?1))"),
    spec("check_result_observations", "project_id = ?1"),
    // Delete pending sources before observations so project removal bypasses their retention guard.
    spec("main_incident_sources", "project_id = ?1"),
    // Write-check launch transports: payloads and their pins before the
    // requests that name them, their owner edges (requests' and waves') after,
    // so the reverse sweep releases every edge before its payload.
    spec("check_transport_payloads", "project_id = ?1"),
    spec("check_transport_pins", "project_id = ?1"),
    spec("check_requests", "project_id = ?1"),
    spec("check_transport_owners", "project_id = ?1"),
    spec("check_test_results", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_observation_relabels", "project_id = ?1 OR observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_deferred_tests", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_observation_passes", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_test_roster", "project_id = ?1"),
    spec("check_audit_findings", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("compile_facts", "project_id = ?1"),
    spec("check_result_workspace_aliases", "project_id = ?1 OR source_observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_main_promotions", "project_id = ?1 OR source_observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_main_filtered_receipts", "project_id = ?1 OR source_observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_result_commit_aliases", "project_id = ?1 OR source_observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("check_result_cache", "project_id = ?1 OR source_observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    spec("codemap_cache", "project_id = ?1"),
    spec("jj_reconcile_intents", "project_id = ?1"),
    spec("jj_reconcile_items", "intent_id IN (SELECT id FROM jj_reconcile_intents WHERE project_id = ?1)"),
    spec("jj_reconcile_incoming_files", "intent_id IN (SELECT id FROM jj_reconcile_intents WHERE project_id = ?1)"),
    spec("jj_reconcile_quarantines", "project_id = ?1"),
    spec("branch_advance_acceptances", "project_id = ?1"),
    spec("jj_branch_recoveries", "project_id = ?1"),
    spec("branch_catch_up_modes", "project_id = ?1"),
    spec("branch_catch_up_events", "project_id = ?1"),
    spec("replay_cost_samples", "project_id = ?1"),
    spec("replay_timeout_blockers", "project_id = ?1"),
    spec("posts", "project_id = ?1"),
    spec("camp_read_cursors", "camp_id IN (SELECT id FROM camps WHERE project_id = ?1)"),
    spec("post_comments", "post_id IN (SELECT id FROM posts WHERE project_id = ?1)"),
    spec("landing_allocations", "project_id = ?1"),
    spec("service_log", "project_id = ?1"),
    spec("service_schedules", "project_id = ?1"),
    // Ledgers with no foreign key to what owns them, so no cascade reaches
    // them. They come last so the reverse walk clears them before the issues,
    // jobs, runs and sessions their predicates select through.
    spec("config_disables", "project_id = ?1"),
    spec("execution_queue", "project_id = ?1"),
    spec("executor_preparation_refusals", "project_id = ?1"),
    spec("held_publications", "project_id = ?1"),
    spec("ingress_endpoints", "project_id = ?1"),
    spec("ingress_events", "project_id = ?1"),
    spec("project_learned_requirements", "project_id = ?1"),
    spec("ref_store_maintenance", "project_id = ?1"),
    spec("ref_store_samples", "project_id = ?1"),
    spec("resource_notices", "project_id = ?1"),
    spec("route_firings", "project_id = ?1"),
    spec("execution_supersessions", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("job_file_activity", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("job_presence", "project_id = ?1 OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("tool_analytics_hourly", "project_id = ?1 OR run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("run_activity_minutes", "run_id IN (SELECT id FROM runs WHERE project_id = ?1)"),
    spec("token_forecast_labels", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    owned("run_batch_requests", &[direct("project_id = ?1"), owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("run_batch_payloads", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("fact_log", &[direct("project_id = ?1"), owner(OwnerSet::Jobs, "actor_job_id IN {ids}")]),
    owned("fact_log_wakes", &[direct("project_id = ?1"), owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("pending_injections", &[owner(OwnerSet::Sessions, "session_id IN {ids}")]),
    owned("prepared_ordinary_launches", &[owner(OwnerSet::Jobs, "job_id IN {ids}"), owner(OwnerSet::Runs, "run_id IN {ids}")]),
    owned("prepared_runtime_calls", &[owner(OwnerSet::Runs, "run_id IN {ids}")]),
    owned("response_invocations", &[direct("project_id = ?1"), owner(OwnerSet::Runs, "caller_run_id IN {ids}")]),
    owned("session_positions", &[owner(OwnerSet::Sessions, "session_id IN {ids}")]),
    owned("turn_embeddings", &[direct("project_id = ?1"), owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("workflow_call", &[owner(OwnerSet::Runs, "run_id IN {ids}"), owner(OwnerSet::Runs, "workflow_run_id IN {ids}")]),
    owned("workflow_journal", &[owner(OwnerSet::Runs, "run_id IN {ids}")]),
    owned("workflow_run", &[direct("project_id = ?1"), owner(OwnerSet::Jobs, "job_id IN {ids}"), owner(OwnerSet::Runs, "run_id IN {ids}")]),
    // Install-local, so not exported (`EXPORT_EXCLUDED`), but nothing else
    // ever removes a deleted project's rows: dismissals have no TTL, and page
    // calls are pruned only per page on insert.
    spec("operator_notification_dismissals", "project_id = ?1"),
    spec("page_calls", "project_id = ?1"),
    // The archive catalog is a live root for content-store GC, so a deleted
    // project's catalog rows would pin its dead pack objects forever. A scope's
    // owner is an execution, or for a thread range the job that holds it.
    spec("history_tier", concat!("(kind = 'execution' AND owner_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))) OR (kind = 'thread_range' AND owner_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), "))")),
    spec("history_tier_runs", concat!("run_id IN (", project_runs!(), ")")),
    owned("history_tier_sessions", &[owner(OwnerSet::Sessions, "session_id IN {ids}")]),
    // Boot recovery and target state read publications globally, so a deleted
    // project's queued or running row would poison them. Legs after their
    // publication: their key to it has no delete action.
    spec("publications", "project_id = ?1"),
    spec("publication_legs", "publication_id IN (SELECT id FROM publications WHERE project_id = ?1)"),
];

/// Tables the sweep audits find project-owned (by an owner-id column or a
/// foreign-key chain) that project deletion deliberately leaves in place, each
/// with why. Everything else they find must be in [`COPY_ORDER`], in
/// [`CHANNEL_KEY_ADDRESSED`], or reached by `ON DELETE CASCADE` from a table
/// the sweep empties.
#[cfg(all(test, feature = "test-utils"))]
const SWEEP_EXCLUDED: &[(&str, &str)] = &[
    ("search_reads", "install-local search telemetry and kept searches, evicted after 30 days together with their search_results (which have no foreign key to it, so sweeping it alone would orphan them)"),
    ("issue_endorsements", "ended stamps retain endorsement history; sweep_project_with_route releases deleted targets and thread pools before sweeping their owners"),
    ("issue_endorsement_events", "immutable endorsement audit, including the release events written before project deletion"),
    ("request_requesters", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_waiting", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_attempts", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_attempt_members", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_chains", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_attempt_carries", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_report_receipts", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("authorization_events", "the append-only authorization journal: install-local evidence, and request_attempts holds a key into it with no delete action"),
    ("object_grant_events", "install-local object grant evidence, keyed by request rather than project and evicted after 14 days"),
    ("grant_uses", "install-local evidence of each run citing a standing grant, kept as security evidence that must not be deleted with a project"),
    ("outbound_calls", "install-local egress evidence retained independently of the originating run and expired by retention"),
    ("session_skyline_watermarks", "source tombstones must outlive a sweep, so a reused session id cannot match an earlier watermark"),
    ("skyline_vibe_mutations", "source tombstones must outlive a sweep, so a reused session id cannot match an earlier watermark"),
    ("main_cadence_interruptions", "this runner's own cancelled main-cadence pass, consumed and deleted by its next boot"),
    ("turn_end_tails_owed", "this runner's turn-end tails not yet run, deleted as each ends and replayed or dropped by its next boot"),
    ("main_cadence_restart_streaks", "this runner's restart history for one main-cadence lane, cleared by the lane's next complete run"),
    ("check_lane_adoptions", "this runner's claim on a remote check attempt, settled by the granting runner at boot"),
    ("check_lane_adoption_waiters", "waiters on one of this runner's adoption claims, deleted with the claim"),
    ("node_scratches", "closed with the project's nodes by execution teardown (node_scratch::lifecycle::close_for_project) before the sweep runs"),
    ("execution_outputs", "execution teardown marks captures for removal; execution_outputs keeps the locator until the file can be unlinked, including while its volume is detached"),
    ("ci_logs_cache", "its run_id is a GitHub Actions run, not a Cairn run"),
    ("inference_verifications", "its run_id is an inference run, not a Cairn run; install hardware"),
    ("inference_runs", "this install's inference machines and deployments"),
    ("inference_generations", "a profile generation on this install's inference machines"),
    ("inference_generation_runs", "a profile generation's hold on this install's own runs"),
    ("machine_service_launches", "this runner's record of which program ran on which of its machines"),
    ("pipe_floor_releases", "this host's fresh-pipe floor experiment"),
    ("token_forecast_spend", "this install's daily spend-cap ledger"),
];

pub(super) const fn spec(table: &'static str, where_sql: &'static str) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Direct(where_sql),
    }
}

/// An entry whose rows are addressed through [`OwnerSet`] id sets, and
/// optionally by project id directly.
pub(super) const fn owned(table: &'static str, clauses: &'static [OwnerClause]) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Owned(clauses),
    }
}

pub(super) const fn owner(set: OwnerSet, sql: &'static str) -> OwnerClause {
    OwnerClause {
        owner: Some(set),
        sql,
    }
}

/// An owned entry's term that names the project directly, binding `?1`.
pub(super) const fn direct(sql: &'static str) -> OwnerClause {
    OwnerClause { owner: None, sql }
}

impl TableCopySpec {
    /// The predicate selecting the rows of this entry the project owns,
    /// binding `?1` to the project id. Owner clauses expand to a subquery over
    /// their id set's own manifest predicate.
    pub(super) fn where_sql(&self) -> String {
        match self.sweep {
            SweepPredicate::Direct(sql) => sql.to_string(),
            SweepPredicate::Owned(clauses) => clauses
                .iter()
                .map(|clause| match clause.owner {
                    None => clause.sql.to_string(),
                    Some(set) => clause
                        .sql
                        .replace(IDS_MARKER, &format!("({})", set.select_ids_sql())),
                })
                .collect::<Vec<_>>()
                .join(" OR "),
        }
    }
}

/// Sweep a stored project, keeping a missing row distinct from a sweep
/// that released no endorsements.
pub async fn sweep_project_by_id(
    db: &LocalDb,
    id: &str,
    device_id: &str,
) -> Result<Option<bool>, DbError> {
    let Some(key) = db
        .query_opt_text("SELECT key FROM projects WHERE id = ?1", (id.to_string(),))
        .await?
    else {
        return Ok(None);
    };
    sweep_project_with_route(db, id, Some(&key), device_id)
        .await
        .map(Some)
}

/// Sweep every row belonging to `project_id`, plus any channel surfaces keyed
/// by `project_key`.
pub async fn sweep_project_with_route(
    db: &LocalDb,
    project_id: &str,
    project_key: Option<&str>,
    device_id: &str,
) -> Result<bool, DbError> {
    let project_id = project_id.to_string();
    let project_key = project_key.map(cairn_uri::canonical_project);
    let device_id = device_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let project_id = project_id.clone();
        let project_key = project_key.clone();
        let device_id = device_id.clone();
        Box::pin(async move {
            // Endorsement history survives the sweep, but no active stamp may
            // keep spending a deleted thread's unit or endorsing deleted work.
            let mut rows = conn
                .query(
                    "SELECT id FROM issues WHERE project_id=?1",
                    (project_id.as_str(),),
                )
                .await?;
            let mut issues = Vec::new();
            while let Some(row) = rows.next().await? {
                issues.push(row.text(0)?);
            }
            drop(rows);
            let mut released = 0;
            for id in issues {
                released += crate::issues::endorsement::release_for_issue(
                    conn, &id, "deleted", now, &device_id,
                )
                .await?;
            }
            let mut rows = conn
                .query(
                    "SELECT id FROM threads WHERE project_id=?1",
                    (project_id.as_str(),),
                )
                .await?;
            let mut threads = Vec::new();
            while let Some(row) = rows.next().await? {
                threads.push(row.text(0)?);
            }
            drop(rows);
            for id in threads {
                released += crate::issues::endorsement::release_for_thread(
                    conn,
                    &id,
                    "thread_deleted",
                    now,
                    &device_id,
                )
                .await?;
            }
            if let Some(project_key) = project_key.as_deref() {
                sweep_channel_surfaces(conn, project_key).await?;
            }
            sweep_project_rows(conn, project_id.as_str()).await?;
            Ok(released > 0)
        })
    })
    .await
}

/// Delete every row the project owns, ending with the project row itself.
async fn sweep_project_rows(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
) -> Result<(), DbError> {
    let _ = cairn_db::stored_status::notifications::project_deleted(conn, project_id).await?;
    conn.execute(
        "UPDATE execution_outputs SET delete_requested_at = COALESCE(delete_requested_at, unixepoch())
          WHERE project_id = ?1",
        (project_id,),
    )
    .await?;
    conn.execute("UPDATE jobs SET current_turn_id = NULL, resume_session_id = NULL, turn_end_check_attempt_id = NULL WHERE project_id = ?1", (project_id,)).await?;
    conn.execute("UPDATE turns SET predecessor_id = NULL WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1)", (project_id,)).await?;
    conn.execute("UPDATE sessions SET replaced_by_id = NULL, parent_session_id = NULL WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1)", (project_id,)).await?;
    conn.execute("UPDATE artifacts SET parent_version_id = NULL WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1)", (project_id,)).await?;
    for spec in COPY_ORDER.iter().rev() {
        // A live thread's intent rejects direct deletion; its owner cascades.
        if matches!(spec.table, "projects" | "labels" | "thread_intent") {
            continue;
        }
        let where_sql = spec.where_sql();
        let bound = || vec![Value::Text(project_id.to_string())];
        let swept = match spec.table {
            "events" => crate::jobs::cleanup::delete_counted_events(conn, &where_sql, bound())
                .await
                .map(drop),
            "event_vibes" => crate::jobs::cleanup::delete_counted_vibes(conn, &where_sql, bound())
                .await
                .map(drop),
            table => conn
                .execute(&format!("DELETE FROM {table} WHERE {where_sql}"), bound())
                .await
                .map(drop)
                .map_err(DbError::from),
        };
        swept.map_err(|error| DbError::Internal(format!("sweeping {}: {error}", spec.table)))?;
    }
    conn.execute("DELETE FROM projects WHERE id = ?1", (project_id,))
        .await
        .map_err(|error| DbError::Internal(format!("sweeping projects: {error}")))?;
    Ok(())
}

#[cfg(all(test, feature = "test-utils"))]
pub(super) mod tests {
    use std::collections::{BTreeSet, HashSet};
    use std::sync::Arc;

    use cairn_db::storage::skyline_watermarks::{record_event_insert, record_vibe_change};

    use super::*;
    use crate::storage::{migrated_test_db, RowExt};

    async fn seed_key_addressed_channel_state(db: &LocalDb, project_key: &str) {
        db.execute_batch(&format!(
            r#"
            INSERT INTO discord_surface(id, guild_id, surface_kind, project_key, updated_at)
              VALUES (101, '1', 'project_category', '{project_key}', 1);
            INSERT INTO discord_surface(id, guild_id, surface_kind, project_key, target_uri, parent_surface_id, updated_at)
              VALUES (102, '1', 'thread_channel', '{project_key}', 'cairn://p/{project_key}/general', 101, 1);
            INSERT INTO discord_surface(id, guild_id, surface_kind, project_key, target_uri, parent_surface_id, updated_at)
              VALUES (103, '1', 'issue_thread', '{project_key}', 'cairn://p/{project_key}/1', 102, 1);
            INSERT INTO channel_state_card(provider, conversation, subject_uri, target_uri, project_key, job_id, created_at, updated_at)
              VALUES ('discord', 'discord:1/103', 'cairn://p/{project_key}/1', 'cairn://p/{project_key}/1', '{project_key}', 'channel-job', 1, 1);
            INSERT INTO channel_conversation_binding(provider, conversation, target_uri, binding_kind, message_classes, bound_at)
              VALUES ('discord', 'discord:1/103', 'cairn://p/{project_key}/1', 'structural', 7, 1);
            INSERT INTO discord_surface(id, guild_id, surface_kind, project_key, target_uri, parent_surface_id, updated_at)
              VALUES (104, '1', 'ambient_home', '{project_key}', 'cairn://p/{project_key}', 101, 1);
            INSERT INTO channel_conversation_binding(provider, conversation, target_uri, binding_kind, message_classes, bound_at)
              VALUES ('discord', 'discord:1/104', 'cairn://p/{project_key}', 'ambient', 8, 1);
            INSERT INTO channel_inbound(id, channel, sender, text, received_at, conversation, target_uri, binding_kind)
              VALUES ('inbound-ambient-{project_key}', 'discord', 'operator', 'who owns this?', 1, 'discord:1/104', 'cairn://p/{project_key}', 'ambient'),
                     ('inbound-thread-{project_key}', 'discord', 'operator', 'hello', 1, 'discord:1/102', 'cairn://p/{project_key}/general', 'structural');
            INSERT INTO route_decision_feedback(project_key, event_id, route_id, decision_node, question, source, recipient_thread, outcome, addresses_from, event_at, swept_at)
              VALUES ('{project_key}', 1, 'ambient-channel', 'pick', 'thread', 'channel_message', 'cairn://p/{project_key}/general', 'admitted', 'firings', 1, 1),
                     ('{project_key}', 2, 'ambient-channel', 'pick', 'thread', 'channel_message', NULL, 'refused', 'firings', 1, 1);
            "#
        ))
        .await
        .unwrap();
    }

    async fn count_rows(db: &LocalDb, table: &str) -> i64 {
        db.query_opt_i64(format!("SELECT COUNT(*) FROM {table}"), ())
            .await
            .unwrap()
            .unwrap()
    }

    pub(in crate::projects) async fn seed_complete_project_graph(db: &LocalDb) {
        db.execute_batch(
            r#"
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws-delete', 'Delete', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('project-delete', 'ws-delete', 'Delete', 'DELETE', '/tmp/delete', 1, 1);
            INSERT INTO action_configs(id, name, project_id, created_at, updated_at)
              VALUES ('action-config-delete', 'action', 'project-delete', 1, 1);
            INSERT INTO skill_configs(id, name, prompt, project_id, created_at, updated_at)
              VALUES ('skill-config-delete', 'skill', 'prompt', 'project-delete', 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
              VALUES ('thread-delete', 'project-delete', 'thread', 1, 1);
            INSERT INTO camps(id, project_id, slug, title, kind, created_at, updated_at)
              VALUES ('camp-delete', 'project-delete', 'talk', 'Talk', 'camp', 1, 1);
            INSERT INTO wake_subscriptions(id, job_id, source_kind, created_at, updated_at, camp_id, subject_key, subject_json)
              VALUES ('camp-subscription-delete', NULL, 'camp', 1, 1, 'camp-delete', 'thread-delete', '{}');
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at, parent_thread_id)
              VALUES ('issue-delete', 'project-delete', 1, 'Issue', 1, 1, 'thread-delete');
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES ('execution-delete', 'recipe', 'issue-delete', 'project-delete', 'completed', 1, 1);
            INSERT INTO queue_placements(id,project_id,execution_id) VALUES ('placement-delete','project-delete','execution-delete');
            INSERT INTO queue_comparisons(id,project_id,execution_id) VALUES ('comparison-delete','project-delete','execution-delete');
            INSERT INTO queue_overrides(id,project_id,execution_id,membership_id,actor_json,operation,comparison_ids_json,created_at)
              VALUES ('override-delete','project-delete','execution-delete','membership','{}','move','["comparison-delete"]',1);
            INSERT INTO queue_placement_jobs(id,project_id) VALUES ('placement-job-delete','project-delete');
            INSERT INTO queue_position_locks(execution_id,project_id,membership_id,actor_json,created_at)
              VALUES ('execution-delete','project-delete','membership','{}',1);
            INSERT INTO jobs(id, execution_id, issue_id, project_id, thread_id, status, created_at, updated_at)
              VALUES ('job-delete', 'execution-delete', 'issue-delete', 'project-delete', 'thread-delete', 'complete', 1, 1);
            INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
              VALUES ('run-delete', 'issue-delete', 'project-delete', 'job-delete', 'completed', 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
              VALUES ('run-successor-delete', 'project-delete', 'job-delete', 'completed', 1, 1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES ('session-delete', 'job-delete', 'codex', 'closed', 1, 1, 1);
            INSERT INTO codex_watchdog_leases(run_id, session_id, provider_turn_id, generation, runner_boot_id, phase, phase_deadline_at, last_provider_progress_at, last_worker_heartbeat_at, armed_at, updated_at, state, successor_run_id)
              VALUES ('run-delete', 'session-delete', 'provider-turn', 'generation', 'boot', 'provider_progress', 1, 1, 1, 1, 1, 'terminalized', 'run-successor-delete');
            INSERT INTO codex_watchdog_lifecycle(id, run_id, session_id, provider_turn_id, generation, kind, successor_run_id, created_at)
              VALUES ('watchdog-event-delete', 'run-delete', 'session-delete', 'provider-turn', 'generation', 'successor_started', 'run-successor-delete', 1);
            INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at, parent_job_id)
              VALUES ('action-run-delete', 'execution-delete', 'node', 'action-config-delete', 'issue-delete', 'project-delete', 'completed', 1, 'job-delete');
            INSERT INTO attachments(project_id, scope, scope_key, ordinal, content_hash, kind, file_name, created_at)
              VALUES ('project-delete', 'project', '', 1, 'attachment-hash', 'file', 'file.txt', 1);
            INSERT INTO check_result_observations(id, project_id, commit_sha, tree_hash, check_name, input_hash, environment_fingerprint, exit_code, verdict, complete, reusable, parser_version, result_schema_version, ran_at, duration_ms, cadence, output_tail)
              VALUES ('observation-delete', 'project-delete', 'commit', 'tree', 'check', 'input', 'env', 0, 'passed', 1, 1, 1, 1, 1, 1, 'write', 'ok');
            INSERT INTO main_incident_budget(project_id, window_started, created_count)
              VALUES ('project-delete', 1, 1);
            INSERT INTO main_incidents(project_id, fingerprint, generation, identity, signature, class, issue_id, created_at)
              VALUES ('project-delete', 'incident-delete', 1, 'check/test', 'signature', 'test', 'issue-delete', 1);
            INSERT INTO main_incident_evidence(project_id, fingerprint, event_key, draft_json, body, observation_id, author_principal_json, appearance_snapshot_json, created_at, issue_id, issue_uri, generation, comment_id, filed_at)
              VALUES ('project-delete', 'incident-delete', 'observation:observation-delete', '{}', 'incident evidence', 'observation-delete', '{}', '{}', 1, 'issue-delete', 'cairn://p/delete/1', 1, 'comment-delete', 2);
            INSERT INTO main_incident_sources(project_id, event_key, observation_id, check_name, platform, commit_sha, created_at, processed_at)
              VALUES ('project-delete', 'observation:observation-delete', 'observation-delete', 'check', 'linux', 'commit', 1, 2);
            INSERT INTO check_requests(id, project_id, observation_id, suite, consumer, requester_ref, priority, state, accepted_at_ms, state_since_ms, updated_ms)
              VALUES ('recorded-handle-delete', 'project-delete', 'observation-delete', 'check', 'requested', 'operator', 'review_check', 'recorded', 1, 1, 1),
                     ('unrecorded-handle-delete', 'project-delete', NULL, 'check', 'requested', 'operator', 'review_check', 'queued', 1, 1, 1);
            INSERT INTO check_test_results(observation_id, test_id, status, flaky)
              VALUES ('observation-delete', 'test', 'passed', 0);
            INSERT INTO check_deferred_tests(observation_id, test_id, duration_ms)
              VALUES ('observation-delete', 'slow-test', 1001);
            INSERT INTO check_result_commit_aliases(project_id, commit_sha, check_name, environment_fingerprint, result_schema_version, source_observation_id, tree_hash, input_hash, disposition, evaluated_at)
              VALUES ('project-delete', 'commit', 'check', 'env', 1, 'observation-delete', 'tree', 'input', 'fresh', 1);
            INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name, source_observation_id, exit_code, passed, output_tail, duration_ms, ran_at)
              VALUES ('project-delete', 'tree', 'input', 'check', 'observation-delete', 0, 1, 'ok', 1, 1);
            INSERT INTO codemap_cache(project_id, base_commit_sha, computed_at, file_count, edge_count, codemap_json)
              VALUES ('project-delete', 'base', 1, 1, 0, '{}');
            INSERT INTO image_refs(project_id, issue_number, ordinal, content_hash, created_at)
              VALUES ('project-delete', 1, 1, 'image-hash', 1);
            INSERT INTO jj_reconcile_intents(id, project_id, store_path, target_branch, destination_commit, created_at, updated_at)
              VALUES ('intent-delete', 'project-delete', '/store', 'main', 'dest', 1, 1);
            INSERT INTO jj_reconcile_items(intent_id, bookmark, status, updated_at)
              VALUES ('intent-delete', 'bookmark', 'completed', 1);
            INSERT INTO jj_reconcile_quarantines(project_id, store_path, bookmark, failure_kind, fingerprint, created_at, updated_at)
              VALUES ('project-delete', '/store', 'bookmark', 'permanent', 'fingerprint', 1, 1);
            INSERT INTO jj_branch_recoveries(id, project_id, store_path, scope, status, phase, budget_class, operation, affected, coordinates, diagnostic, next_repair_at, created_at, updated_at)
              VALUES ('recovery-delete', 'project-delete', '/store', 'branch', 'fenced', 'replay', 'interactive', 'operation', '[]', '{}', 'repair pending', 1, 1, 1);
            INSERT INTO branch_catch_up_modes(project_id, store_path, bookmark, mode, job_id, set_by, set_at, review_paths, reviewed_through, reviewed_by, reviewed_at)
              VALUES ('project-delete', '/store', 'bookmark', 'merge', 'job-delete', 'human', 1, '[]', 'base', 'human', 1);
            INSERT INTO branch_catch_up_events(project_id, store_path, bookmark, kind, actor, detail, at)
              VALUES ('project-delete', '/store', 'bookmark', 'set', 'human', '{}', 1);
            INSERT INTO replay_cost_samples(project_id, store_path, branch, engine_version, budget_class, outcome, recorded_at, evidence_json)
              VALUES ('project-delete', '/store', 'bookmark', 1, 'explicit', 'installed', 1, '{}');
            INSERT INTO replay_timeout_blockers(project_id, store_path, branch, head, base, mode, resolution, engine_version, base_branch, recorded_at, evidence_json)
              VALUES ('project-delete', '/store', 'bookmark', 'head', 'base', 'replay', 'none', 1, 'main', 1, '{}');
            INSERT INTO job_browsers(id, job_id, project_id, slug, webview_label, status, created_at)
              VALUES ('browser-delete', 'job-delete', 'project-delete', 'browser', 'browser', 'closed', 1);
            INSERT INTO job_repls(id, job_id, project_id, slug, interpreter, generation, status, created_at)
              VALUES ('repl-delete', 'job-delete', 'project-delete', 'repl', 'python', 1, 'exited', 1);
            INSERT INTO repl_exchanges(id, repl_id, project_id, generation, seq, origin, code, status, started_at)
              VALUES ('exchange-delete', 'repl-delete', 'project-delete', 1, 1, 'agent', '1', 'complete', 1);
            INSERT INTO job_terminals(id, job_id, project_id, run_id, session_id, command, status, created_at)
              VALUES ('terminal-delete', 'job-delete', 'project-delete', 'run-delete', 'session', 'true', 'exited', 1);
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, opened_at, updated_at)
              VALUES ('merge-delete', 'job-delete', 'project-delete', 'issue-delete', 'MR', 'source', 'main', 1, 1);
            INSERT INTO merge_attempt_events(event_id, attempt_id, sequence, project_id, merge_request_id, job_id, state, target_ref, source_ref, policy_json, created_at)
              VALUES ('merge-event-delete', 'attempt', 1, 'project-delete', 'merge-delete', 'job-delete', 'succeeded', 'main', 'source', '{}', 1);
            INSERT INTO human_base_merge_policy_events(event_id, project_id, prior_policy_json, policy_json, actor_principal_json, appearance_snapshot_json, created_at)
              VALUES ('merge-policy-event-delete', 'project-delete', '{}', '{}', '{}', '{}', 1);
            INSERT INTO posts(project_id, camp_id, content, author_principal_json, appearance_snapshot_json)
              VALUES ('project-delete', 'camp-delete', 'post', '{}', '{}');
            INSERT INTO post_comments(post_id, content, author_principal_json, appearance_snapshot_json)
              VALUES ((SELECT id FROM posts WHERE project_id = 'project-delete'), 'comment', '{}', '{}');
            INSERT INTO comments(id, thread_id, content, source, created_at)
              VALUES ('comment-delete', 'thread-delete', 'comment', 'user', 1);
            INSERT INTO thread_read_positions(thread_id, acknowledged_event_rowid, updated_at)
              VALUES ('thread-delete', 0, 1);
            INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, status, origin, proposer_principal_json, created_at, updated_at)
              VALUES ('tenet-delete', 'project-delete', 1, 'thread-delete', 'q', 'proposed', 'standing', '{"kind":"agent","node":"cairn://p/delete/thread-delete","run_id":null}', 1, 1);
            INSERT INTO tenet_ruling_imports(thread_id, project_id, imported_at)
              VALUES ('thread-delete', 'project-delete', 1);
            INSERT INTO tenet_evidence_events(id, project_id, source_uri, source_kind, dedupe_key, owner_device_id, text, created_at)
              VALUES ('evidence-event-delete', 'project-delete', 'cairn://p/delete/1', 'issue_resolution', 'issue:issue-delete:merged:0', 'device', 'work', 1);
            INSERT INTO tenet_evidence(id, project_id, tenet_id, event_id, source_uri, sign, confidence, model, owner_device_id, evaluated_at)
              VALUES ('evidence-delete', 'project-delete', 'tenet-delete', 'evidence-event-delete', 'cairn://p/delete/1', 'supports', 0.9, 'm', 'device', 1);
            INSERT INTO wake_schedules(id, home_kind, home_id, every_ms, anchor_at, reason, created_by)
              VALUES ('schedule-delete', 'thread', 'thread-delete', 1000, 1, 'reason', 'user');
            INSERT INTO wake_conditions(id, home_kind, home_id, sql, reason, created_by)
              VALUES ('condition-delete', 'thread', 'thread-delete', 'SELECT 1', 'reason', 'user');
            INSERT INTO feed_cursors(home_kind, home_id) VALUES ('thread', 'thread-delete');
            INSERT INTO landing_allocations(id, project_id, kind, value, name, provisional, branch, allocated_at)
              VALUES ('allocation-delete', 'project-delete', 'migration', 2, '0002_x', 'NEXT_x', 'agent/delete', 1);
            INSERT INTO recipe_option_sets(project_id, candidates_hash, candidates, created_at)
              VALUES ('project-delete', 'hash-delete', '[]', 1);
            INSERT INTO recipe_resolutions(id, project_id, issue_id, execution_id, created_at, created_by_kind, source, resolved_recipe, measured_by, reason, candidates_hash, preview)
              VALUES ('resolution-delete', 'project-delete', 'issue-delete', 'execution-delete', 1, 'agent', 'named', 'recipe', 'named by creator', 'named', 'hash-delete', '[]');
            INSERT INTO execution_agent_edits(id, execution_id, agent_id, created_at, changed, before, after)
              VALUES ('edit-delete', 'execution-delete', 'builder', 1, '[]', '{}', '{}');
            INSERT INTO service_log(project_id, service, kind, text, created_at)
              VALUES ('project-delete', 'echo', 'lifecycle', 'started', 1);
            INSERT INTO thread_services(id, project_id, thread_id, name, version, data, source_hash, created_at)
              VALUES ('service-delete', 'project-delete', 'thread-delete', 'tutor', 1, '{}', 'h', 1);
            INSERT INTO service_log(project_id, owner_thread, service, kind, text, created_at)
              VALUES ('project-delete', 'thread-delete', 'tutor', 'lifecycle', 'started', 1);
            INSERT INTO service_schedules(project_id, owner_thread, service, entry_key, method, every_ms, anchor_at, created_at, updated_at)
              VALUES ('project-delete', 'thread-delete', 'tutor', 'entry', 'tick', 1000, 1, 1, 1);
            "#,
        )
        .await
        .unwrap();
        // Its own statement: in the batch above, its base_commit column would sit
        // in one literal with `INSERT INTO jobs` and read to cairn-db's
        // jobs.base_commit reach guard as a query of the jobs row.
        db.execute_batch(
            r#"
            INSERT INTO branch_advance_acceptances(id, project_id, store_path, branch, head_before, head_after, base_branch, base_commit, captured_operation, accepted_operation, dropped_commits_json, inherited_drops_json, status, created_at, settled_at, export_state)
              VALUES ('acceptance-delete', 'project-delete', '/store', 'bookmark', 'before', 'after', 'main', 'dest', 'op-captured', 'op-accepted', '[]', '[]', 'accepted', 1, 1, 'exported');
            "#,
        )
        .await
        .unwrap();
    }

    #[test]
    fn channel_key_manifest_lists_uri_addressed_tables_explicitly() {
        // The schema cannot distinguish a project URI in `target_uri` from any
        // other string, so this part of the manifest is necessarily maintained
        // by hand rather than discovered through a column or foreign key.
        for table in ["channel_conversation_binding", "channel_inbound"] {
            assert!(
                CHANNEL_KEY_ADDRESSED.iter().any(|spec| spec.table == table),
                "{table} addresses projects by target URI but is absent from the channel sweep"
            );
        }
    }

    #[tokio::test]
    async fn routed_delete_sweeps_channel_state() {
        let db = Arc::new(migrated_test_db("project-delete-channels.db").await);
        seed_complete_project_graph(&db).await;
        seed_key_addressed_channel_state(&db, "delete").await;
        db.execute_batch(
            r#"
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('project-other', 'ws-delete', 'Other', 'OTHER', '/tmp/other', 1, 1);
            INSERT INTO jobs(id, issue_id, project_id, status, created_at, updated_at)
              VALUES ('job-issue-only', 'issue-delete', 'project-other', 'complete', 1, 1);
            INSERT INTO runs(id, issue_id, job_id, status, created_at, updated_at)
              VALUES ('run-issue-only', 'issue-delete', 'job-issue-only', 'completed', 1, 1);
            INSERT INTO prompts(id, run_id, questions, job_id, created_at)
              VALUES ('prompt-delete', 'run-issue-only', '[]', 'job-issue-only', 1);
            INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, status, created_at)
              VALUES ('permission-delete', 'run-issue-only', 'tool', 'write', '{}', 'pending', 1);
            INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, job_id, rendered_text, rendering, status, created_at)
              VALUES ('outbound-delete', 'discord', 'question', 'prompt-delete:0', 'discord:1/103', 'job-issue-only', 'Question?', 'text', 'pending', 1);
            INSERT INTO channel_ask_action(action_ref, kind)
              VALUES ('prompt-delete', 'question'), ('permission-delete', 'permission');
            INSERT INTO channel_ask_resolution(binding_ref, action_ref, kind, answer, winner_provider, winner_conversation, resolved_at)
              VALUES ('prompt-delete:0', 'prompt-delete', 'question', 'yes', 'discord', 'discord:1/103', 1),
                     ('permission-delete', 'permission-delete', 'permission', 'allow', 'discord', 'discord:1/103', 1);
            "#,
        )
        .await
        .unwrap();

        // `run-issue-only` has no project_id: its events once left only by the
        // runs cascade, which no counter sees.
        const SESSION: &str = "8b0f6c1e-5d2a-4c3b-9f7e-1a2b3c4d5e6f";
        db.execute_batch(&format!(
            r#"
            INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
              VALUES ('event-project-run', 'run-delete', '{SESSION}', 1, 1, 'text', '{{}}', 1),
                     ('event-issue-run', 'run-issue-only', '{SESSION}', 2, 2, 'text', '{{}}', 2);
            INSERT INTO event_vibes(event_id, session_id, css_color, phase, friction, model, created_at, revision)
              VALUES ('event-issue-run', '{SESSION}', '#fff', 0.5, 0.5, 'm', 1, 7);
            "#
        ))
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                record_event_insert(conn, "event-project-run").await?;
                record_event_insert(conn, "event-issue-run").await?;
                record_vibe_change(conn, SESSION, "event-issue-run", 1).await
            })
        })
        .await
        .unwrap();
        let watermark = |db: Arc<LocalDb>| async move {
            db.query_all(
                "SELECT event_count, vibe_count FROM session_skyline_watermarks WHERE session_id = ?1",
                (SESSION.to_string(),),
                |row| Ok((row.i64(0)?, row.i64(1)?)),
            )
            .await
            .unwrap()
        };
        assert_eq!(watermark(db.clone()).await, [(2, 1)]);

        sweep_project_by_id(&db, "project-delete", "test-device")
            .await
            .unwrap();

        assert_eq!(count_rows(&db, "events").await, 0);
        // The summary row and the vibe's journal entry survive as tombstones.
        assert_eq!(watermark(db.clone()).await, [(0, 0)]);
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM skyline_vibe_mutations WHERE session_id = ?1 AND event_id = 'event-issue-run'",
                (SESSION.to_string(),)
            )
            .await
            .unwrap(),
            Some(1)
        );

        for table in [
            "discord_surface",
            "channel_state_card",
            "channel_conversation_binding",
            "channel_inbound",
            "channel_outbound",
            "channel_ask_action",
            "channel_ask_resolution",
            "route_decision_feedback",
        ] {
            assert_eq!(count_rows(&db, table).await, 0, "{table} retained rows");
        }
    }

    /// A pending delivery row of a message to the operator goes with its
    /// project even when the job named on it is not the project's, so no row
    /// outlives its message to be sent unattributed. Another project's row
    /// stays.
    #[tokio::test]
    async fn routed_delete_sweeps_operator_delivery_rows_by_their_message() {
        let db = Arc::new(migrated_test_db("project-delete-operator.db").await);
        seed_complete_project_graph(&db).await;
        db.execute_batch(
            r#"
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('project-kept', 'ws-delete', 'Kept', 'KEPT', '/tmp/kept', 1, 1);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES ('m-delete', 'project-delete', 'cairn://p/delete/thread', 'job-elsewhere', 'imessage', 'Ship it?', 1),
                     ('m-kept', 'project-kept', 'cairn://p/kept/thread', 'job-elsewhere', 'imessage', 'Ship it?', 1);
            INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, job_id, rendered_text, rendering, status, created_at)
              VALUES ('m-delete', 'imessage', 'operator', 'operator:m-delete', 'operator', 'job-elsewhere', 'Ship it?', 'text', 'pending', 1),
                     ('m-kept', 'imessage', 'operator', 'operator:m-kept', 'operator', 'job-elsewhere', 'Ship it?', 'text', 'pending', 1);
            "#,
        )
        .await
        .unwrap();

        sweep_project_by_id(&db, "project-delete", "test-device")
            .await
            .unwrap();

        let remaining = |table: &'static str| {
            let db = db.clone();
            async move {
                db.query_all(format!("SELECT id FROM {table} ORDER BY id"), (), |row| {
                    row.text(0)
                })
                .await
                .unwrap()
            }
        };
        assert_eq!(
            remaining("operator_messages").await,
            vec!["m-kept".to_string()]
        );
        assert_eq!(
            db.query_all(
                "SELECT id FROM channel_outbound WHERE kind = 'operator' ORDER BY id",
                (),
                |row| row.text(0)
            )
            .await
            .unwrap(),
            vec!["m-kept".to_string()]
        );
    }

    #[tokio::test]
    async fn turso_enforces_declared_foreign_key_delete_actions() {
        let db = migrated_test_db("project-delete-fk-enforcement.db").await;
        seed_complete_project_graph(&db).await;

        let error = db
            .execute("DELETE FROM projects WHERE id = 'project-delete'", ())
            .await
            .unwrap_err();
        let diagnostic = error.to_string().to_ascii_lowercase();
        assert!(
            diagnostic.contains("foreign key") && diagnostic.contains("constraint"),
            "unexpected delete error: {diagnostic}"
        );

        db.execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-cascade', 'ws-delete', 'Cascade', 'CASCADE', '/tmp/cascade', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO action_configs(id, name, project_id, created_at, updated_at)
             VALUES ('action-cascade', 'action', 'project-cascade', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute("DELETE FROM projects WHERE id = 'project-cascade'", ())
            .await
            .unwrap();
        assert!(
            db.query_opt_text(
                "SELECT id FROM action_configs WHERE id = 'action-cascade'",
                (),
            )
            .await
            .unwrap()
            .is_none(),
            "ON DELETE CASCADE must remove the child row"
        );
    }

    /// Columns that name an owner by id. A table carrying one is project-owned
    /// whether or not a foreign key says so: the admission and launch ledgers
    /// key on job and run ids with no constraint at all.
    pub(in crate::projects) const OWNER_COLUMNS: &[&str] = &[
        "project_id",
        "project_key",
        "issue_id",
        "thread_id",
        "execution_id",
        "job_id",
        "run_id",
        "session_id",
    ];

    /// One declared foreign key: `child` references `parent`, and deleting the
    /// parent row does `on_delete` (upper-case, `NO ACTION` when undeclared).
    pub(in crate::projects) struct ForeignKey {
        pub(in crate::projects) child: String,
        pub(in crate::projects) parent: String,
        pub(in crate::projects) on_delete: String,
    }

    pub(in crate::projects) async fn schema_tables(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' \
             AND name NOT LIKE '__turso%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    pub(in crate::projects) async fn foreign_keys(db: &LocalDb) -> Vec<ForeignKey> {
        let mut keys = Vec::new();
        for child in schema_tables(db).await {
            let rows = db
                .query_all(
                    format!("SELECT \"table\", on_delete FROM pragma_foreign_key_list('{child}')"),
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?.to_ascii_uppercase())),
                )
                .await
                .unwrap();
            keys.extend(rows.into_iter().map(|(parent, on_delete)| ForeignKey {
                child: child.clone(),
                parent,
                on_delete,
            }));
        }
        keys
    }

    /// What "project-owned" means to every project-data audit (the sweep's here,
    /// the export's beside `export_plan`): each table with an owner-id column,
    /// and each table a foreign-key chain ties to `projects` or to such a table,
    /// since a child of a project-owned row is the project's too.
    pub(in crate::projects) async fn project_owned_tables(db: &LocalDb) -> BTreeSet<String> {
        let mut owned = BTreeSet::from(["projects".to_string()]);
        for table in schema_tables(db).await {
            let columns = db
                .query_all(
                    format!("SELECT name FROM pragma_table_info('{table}')"),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            if columns
                .iter()
                .any(|column| OWNER_COLUMNS.contains(&column.as_str()))
            {
                owned.insert(table);
            }
        }
        let keys = foreign_keys(db).await;
        loop {
            let discovered: Vec<String> = keys
                .iter()
                .filter(|key| owned.contains(&key.parent) && !owned.contains(&key.child))
                .map(|key| key.child.clone())
                .collect();
            if discovered.is_empty() {
                break;
            }
            owned.extend(discovered);
        }
        owned
    }

    /// The tables a project's deletion empties by statement: the manifest
    /// (less the workspace label vocabulary, which it never deletes), the
    /// key-addressed channel ledgers, and the operator notifications that
    /// `sweep_project_rows` clears through the notification projection first.
    fn swept_by_statement() -> HashSet<&'static str> {
        COPY_ORDER
            .iter()
            .map(|spec| spec.table)
            .filter(|table| !matches!(*table, "labels" | "thread_intent"))
            .chain(CHANNEL_KEY_ADDRESSED.iter().map(|spec| spec.table))
            .chain(["operator_notifications"])
            .collect()
    }

    /// The tables a project's deletion empties: those swept by statement, and
    /// every table an `ON DELETE CASCADE` chain hangs from one of them.
    fn swept_tables(keys: &[ForeignKey]) -> HashSet<String> {
        let mut swept: HashSet<String> = swept_by_statement()
            .into_iter()
            .map(str::to_string)
            .collect();
        loop {
            let discovered: Vec<String> = keys
                .iter()
                .filter(|key| {
                    key.on_delete == "CASCADE"
                        && swept.contains(&key.parent)
                        && !swept.contains(&key.child)
                })
                .map(|key| key.child.clone())
                .collect();
            if discovered.is_empty() {
                break;
            }
            swept.extend(discovered);
        }
        swept
    }

    /// Project-owned tables a project's deletion leaves rows in without a
    /// recorded reason.
    async fn unswept_project_tables(db: &LocalDb) -> Vec<String> {
        let swept = swept_tables(&foreign_keys(db).await);
        let excluded: HashSet<&str> = SWEEP_EXCLUDED.iter().map(|(table, _)| *table).collect();
        project_owned_tables(db)
            .await
            .into_iter()
            .filter(|table| !swept.contains(table) && !excluded.contains(table.as_str()))
            .collect()
    }

    /// Every project-owned table is emptied when its project is deleted, by the
    /// manifest, the channel sweep or a cascade from either, or is excluded with
    /// a reason; a migration that adds one fails here instead of leaving its
    /// rows behind every deleted project. The exclusions name real tables the
    /// sweep does not also empty, and a table added in neither list is caught,
    /// by foreign key and by owner-id column, while a cascading child is not.
    #[tokio::test]
    async fn sweep_manifest_covers_every_table_referencing_projects() {
        let db = migrated_test_db("project-sweep-coverage.db").await;
        let tables: HashSet<String> = schema_tables(&db).await.into_iter().collect();
        let owned = project_owned_tables(&db).await;
        for anchor in ["issues", "events", "workflow_run", "turns"] {
            assert!(
                owned.contains(anchor),
                "{anchor} is not found project-owned"
            );
        }

        let missing = unswept_project_tables(&db).await;
        assert!(
            missing.is_empty(),
            "project-owned tables a project's deletion leaves rows in: {missing:?}. Add each \
             to COPY_ORDER in projects/migrate.rs, or to SWEEP_EXCLUDED there with a \
             one-line reason"
        );
        let swept = swept_tables(&foreign_keys(&db).await);
        let mut excluded = HashSet::new();
        for (table, reason) in SWEEP_EXCLUDED {
            assert!(excluded.insert(*table), "{table} is excluded twice");
            assert!(tables.contains(*table), "excluded {table} is not a table");
            assert!(
                !swept.contains(*table),
                "{table} is both swept and excluded"
            );
            assert!(
                !reason.trim().is_empty(),
                "{table} is excluded without a reason"
            );
        }

        // Negative control: a table owned by a foreign key to `projects`, one
        // owned by an owner-id column, and a cascading child of a swept table,
        // which deletion empties and so is not reported.
        db.execute_batch(
            "CREATE TABLE sweep_canary_key(id TEXT PRIMARY KEY, project TEXT REFERENCES projects(id));
             CREATE TABLE sweep_canary_column(id TEXT PRIMARY KEY, run_id TEXT);
             CREATE TABLE sweep_canary_cascade(id TEXT PRIMARY KEY, issue TEXT REFERENCES issues(id) ON DELETE CASCADE);",
        )
        .await
        .unwrap();
        assert_eq!(
            unswept_project_tables(&db).await,
            ["sweep_canary_column", "sweep_canary_key"]
        );
    }

    /// A value one column accepts: the fixture's owner when it names one, the
    /// first literal its `CHECK (<column> IN (...))` allows, and otherwise a
    /// placeholder of its declared type.
    fn seed_value(table: &str, create_sql: &str, column: &str, declared: &str) -> String {
        let owner = match column {
            "project_id" => Some("project-delete"),
            "issue_id" => Some("issue-delete"),
            "execution_id" | "owner_id" => Some("execution-delete"),
            "job_id" | "actor_job_id" => Some("job-delete"),
            "run_id" | "caller_run_id" | "workflow_run_id" => Some("run-delete"),
            "session_id" => Some("session-delete"),
            "thread_id" => Some("thread-delete"),
            "publication_id" => Some("publications-delete"),
            "request_id" if table != "runtime_admission_requests" => {
                Some("runtime_admission_requests-delete")
            }
            _ => None,
        };
        if let Some(owner) = owner {
            return format!("'{owner}'");
        }
        // A table rebuilt and renamed keeps its CHECKs with a keyword column
        // (`trigger`) quoted.
        for check in [
            format!("CHECK ({column} IN ("),
            format!("CHECK({column} IN ("),
            format!("CHECK (\"{column}\" IN ("),
            format!("CHECK(\"{column}\" IN ("),
        ] {
            if let Some(at) = create_sql.find(&check) {
                let rest = &create_sql[at + check.len()..];
                return rest[..rest.find([',', ')']).unwrap()].trim().to_string();
            }
        }
        let declared = declared.to_ascii_uppercase();
        if declared.contains("INT") {
            "1".into()
        } else if declared.contains("REAL") {
            "1.0".into()
        } else if declared.contains("BLOB") {
            "X'00'".into()
        } else if column.ends_with("_json") {
            "'{}'".into()
        } else {
            format!("'{table}-delete'")
        }
    }

    /// One row in `table` that the fixture project owns, every required column
    /// filled from the table's own schema.
    async fn seed_owned_row(db: &LocalDb, table: &str) {
        let create_sql = db
            .query_opt_text(
                format!("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = '{table}'"),
                (),
            )
            .await
            .unwrap()
            .unwrap();
        let columns = db
            .query_all(
                format!(
                    "SELECT name, type, \"notnull\", dflt_value IS NOT NULL, pk FROM pragma_table_info('{table}')"
                ),
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?, row.i64(4)?)),
            )
            .await
            .unwrap();
        let (names, values): (Vec<String>, Vec<String>) = columns
            .into_iter()
            .filter(|(name, _, notnull, defaulted, pk)| {
                OWNER_COLUMNS.contains(&name.as_str())
                    || *pk > 0
                    || (*notnull == 1 && *defaulted == 0)
                    || name == "owner_id"
            })
            .map(|(name, declared, ..)| {
                let value = seed_value(table, &create_sql, &name, &declared);
                (format!("\"{name}\""), value)
            })
            .unzip();
        let sql = format!(
            "INSERT INTO {table}({}) VALUES ({})",
            names.join(", "),
            values.join(", ")
        );
        db.execute(sql.as_str(), ())
            .await
            .unwrap_or_else(|error| panic!("seeding {table}: {sql}: {error}"));
    }

    /// Deleting a project empties each ledger the restored sweep audit found
    /// its deletion leaving behind, through the manifest entry each was given.
    #[tokio::test]
    async fn project_deletion_empties_the_ledgers_the_sweep_audit_found() {
        const LEDGERS: &[&str] = &[
            "config_disables",
            "execution_queue",
            "executor_preparation_refusals",
            "held_publications",
            "ingress_endpoints",
            "ingress_events",
            "project_learned_requirements",
            "ref_store_maintenance",
            "ref_store_samples",
            "resource_notices",
            "route_firings",
            "execution_supersessions",
            "job_file_activity",
            "job_presence",
            "tool_analytics_hourly",
            "run_activity_minutes",
            "token_forecast_labels",
            "run_batch_requests",
            "run_batch_payloads",
            "fact_log",
            "fact_log_wakes",
            "pending_injections",
            "prepared_ordinary_launches",
            "prepared_runtime_calls",
            "response_invocations",
            "session_positions",
            "turn_embeddings",
            "workflow_call",
            "workflow_journal",
            "workflow_run",
            "operator_notification_dismissals",
            "page_calls",
            "history_tier",
            "history_tier_runs",
            "history_tier_sessions",
            "publications",
            "publication_legs",
        ];
        let db = migrated_test_db("project-delete-ledgers.db").await;
        seed_complete_project_graph(&db).await;
        seed_owned_row(&db, "runtime_admission_requests").await;
        db.execute_batch(
            "INSERT INTO thread_intent(thread_id, id) VALUES ('thread-delete', 1);
             INSERT INTO thread_journal(thread_id, id, kind, note)
               VALUES ('thread-delete', 1, 'event', 'test');",
        )
        .await
        .unwrap();
        for table in LEDGERS {
            seed_owned_row(&db, table).await;
            assert_eq!(count_rows(&db, table).await, 1, "{table} was not seeded");
        }

        sweep_project_by_id(&db, "project-delete", "test-device")
            .await
            .unwrap();

        let kept: Vec<&str> = futures_util::future::join_all(
            LEDGERS
                .iter()
                .map(|table| async { (*table, count_rows(&db, table).await) }),
        )
        .await
        .into_iter()
        .filter(|(_, rows)| *rows > 0)
        .map(|(table, _)| table)
        .collect();
        assert!(kept.is_empty(), "project deletion kept rows in {kept:?}");
        assert_eq!(count_rows(&db, "thread_intent").await, 0);
        assert_eq!(count_rows(&db, "thread_journal").await, 0);
    }

    /// A project's buckets, their bindings and their upload leases go with it,
    /// children first since every bucket key is RESTRICT, and another
    /// project's bucket stays. The install's blob inventory is no project's.
    #[tokio::test]
    async fn project_deletion_sweeps_buckets_and_keeps_the_blob_inventory() {
        let db = migrated_test_db("project-delete-buckets.db").await;
        seed_complete_project_graph(&db).await;
        db.execute_batch(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project-other', 'ws-delete', 'Other', 'OTHER', '/tmp/other', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('thread-other', 'project-other', 'thread', 1, 1);
             INSERT INTO buckets(id, project_id, thread_id, name, max_bytes, retention_policy_json,
                 sensitivity, created_by_principal_json, created_by_appearance_json,
                 approved_request_id, created_at)
               VALUES ('bucket-delete', 'project-delete', 'thread-delete', 'data', 1024, '{}',
                       'internal', '{}', '{}', 'request-1', 1),
                      ('bucket-other', 'project-other', 'thread-other', 'data', 1024, '{}',
                       'internal', '{}', '{}', 'request-2', 1);
             INSERT INTO bucket_blobs(sha256, size_bytes, verified_at, state)
               VALUES ('sha-shared', 3, 1, 'present');
             INSERT INTO bucket_objects(id, bucket_id, path, kind, sha256, size_bytes,
                 creator_principal_json, creator_appearance_json, created_at)
               VALUES ('object-delete', 'bucket-delete', 'a.txt', 'binding', 'sha-shared', 3, '{}', '{}', 1),
                      ('object-other', 'bucket-other', 'a.txt', 'binding', 'sha-shared', 3, '{}', '{}', 1);
             INSERT INTO bucket_uploads(id, bucket_id, path, mutation, sha256, size_bytes,
                 principal_json, created_at, expires_at, upload_mode, state)
               VALUES ('upload-delete', 'bucket-delete', 'b.txt', 'create', 'sha-shared', 3, '{}',
                       1, 2, 'staged', 'open');",
        )
        .await
        .unwrap();

        sweep_project_by_id(&db, "project-delete", "test-device")
            .await
            .unwrap();

        let ids = |table: &'static str, key: &'static str| {
            let db = &db;
            async move {
                db.query_all(
                    format!("SELECT {key} FROM {table} ORDER BY {key}"),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap()
            }
        };
        assert_eq!(ids("buckets", "id").await, ["bucket-other"]);
        assert_eq!(ids("bucket_objects", "id").await, ["object-other"]);
        assert!(ids("bucket_uploads", "id").await.is_empty());
        assert_eq!(ids("bucket_blobs", "sha256").await, ["sha-shared"]);
    }

    /// Foreign keys into a table the sweep empties that would refuse the
    /// deletion or orphan their rows: held by a table the sweep does not empty
    /// by statement, with an action other than `CASCADE`. `NO ACTION` and
    /// `RESTRICT` fail the project's deletion outright once a row exists;
    /// `SET NULL` and `SET DEFAULT` keep the row, which is only right for a
    /// table excluded with a reason.
    fn non_cascading_dependents(keys: &[ForeignKey]) -> Vec<String> {
        let by_statement = swept_by_statement();
        let swept = swept_tables(keys);
        let excluded: HashSet<&str> = SWEEP_EXCLUDED.iter().map(|(table, _)| *table).collect();
        let mut found: Vec<String> = keys
            .iter()
            .filter(|key| swept.contains(&key.parent) && !by_statement.contains(key.child.as_str()))
            .filter(|key| match key.on_delete.as_str() {
                "CASCADE" => false,
                "SET NULL" | "SET DEFAULT" => !excluded.contains(key.child.as_str()),
                _ => true,
            })
            .map(|key| format!("{} -> {} ({})", key.child, key.parent, key.on_delete))
            .collect();
        found.sort();
        found.dedup();
        found
    }

    /// Every foreign key that reaches, directly or through other project-owned
    /// tables, into what a project's deletion empties either cascades or is
    /// held by a table the sweep empties itself. A non-cascading key held
    /// anywhere else makes deleting a project with such a row fail, or leaves
    /// the row behind unclassified.
    #[tokio::test]
    async fn sweep_manifest_covers_transitive_non_cascade_dependencies() {
        let db = migrated_test_db("project-sweep-transitive.db").await;
        let found = non_cascading_dependents(&foreign_keys(&db).await);
        assert!(
            found.is_empty(),
            "non-cascading foreign keys into tables a project's deletion empties, held by tables \
             it does not: {found:?}. Add each holder to COPY_ORDER in projects/migrate.rs, make \
             its key ON DELETE CASCADE, or (for SET NULL) exclude it in SWEEP_EXCLUDED with a \
             reason"
        );

        // Negative control: a key with no delete action into a cascading child
        // of the manifest, and an unexcluded SET NULL key into the manifest.
        db.execute_batch(
            "CREATE TABLE sweep_canary_cascade(id TEXT PRIMARY KEY, issue TEXT REFERENCES issues(id) ON DELETE CASCADE);
             CREATE TABLE sweep_canary_blocking(id TEXT PRIMARY KEY, parent TEXT REFERENCES sweep_canary_cascade(id));
             CREATE TABLE sweep_canary_nulled(id TEXT PRIMARY KEY, job TEXT REFERENCES jobs(id) ON DELETE SET NULL);",
        )
        .await
        .unwrap();
        assert_eq!(
            non_cascading_dependents(&foreign_keys(&db).await),
            [
                "sweep_canary_blocking -> sweep_canary_cascade (NO ACTION)",
                "sweep_canary_nulled -> jobs (SET NULL)",
            ]
        );
    }

    #[tokio::test]
    async fn channel_key_manifest_covers_project_key_columns() {
        let db = migrated_test_db("channel-key-coverage.db").await;
        let tables = db
            .query_all(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let manifest_tables = CHANNEL_KEY_ADDRESSED
            .iter()
            .map(|spec| spec.table)
            .collect::<HashSet<_>>();

        for table in tables {
            let columns = db
                .query_all(format!("PRAGMA table_info({table})"), (), |row| row.text(1))
                .await
                .unwrap();
            if columns.iter().any(|column| column == "project_key") {
                assert!(
                    manifest_tables.contains(table.as_str()),
                    "table {table} has project_key but is absent from the channel sweep"
                );
            }
        }
    }
}
