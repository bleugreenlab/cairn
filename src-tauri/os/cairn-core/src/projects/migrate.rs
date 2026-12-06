use cairn_db::turso::Value;

use crate::storage::{DbError, LocalDb};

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
/// The schema-derived `COPY_ORDER` coverage test cannot see them by
/// construction, which is how they survived project deletion.
///
/// Every table here is private-lineage: its rows live in the per-install
/// database whichever database owns the project row. That is why this sweep
/// takes the private handle explicitly instead of riding the project graph's
/// owning-database connection, just as `DbState::remove_project_route` deletes
/// its route from `self.local`.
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
    // checkout on this install, so a deleted or moved project carries none of
    // it along.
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
        format!(
            "SELECT id FROM {} WHERE {}",
            self.table(),
            spec.local_where_sql()
        )
    }
}

/// The marker an owner-addressed clause leaves for its id set.
const IDS_MARKER: &str = "{ids}";

/// One OR'd term of a private entry's sweep predicate.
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
    /// Binds `?1` = the project id and may subquery any table that lives in the
    /// same database as the entry itself.
    Direct(&'static str),
    /// OR'd clauses, each addressed through one shared-lineage id set. Written
    /// once and expanded two ways — to subqueries when both lineages share a
    /// database, to bound id lists when they do not — so the two paths cannot
    /// drift apart.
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

// One ownership manifest serves move-to-team, project deletion, and project
// export (`super::export`, which reads each entry's sweep predicate as the
// answer to "which of this table's rows does the project own"). Entries are
// parent-before-child so copy can walk forward and deletion can walk in
// reverse. Private-only tables have no copy predicate; mixed-scope tables may
// copy a narrower replicated subset while sweeping every locally owned row.
pub(super) const COPY_ORDER: &[TableCopySpec] = &[
    spec("projects", "id = ?1"),
    delete_only("labels", "1 = 0"),
    // Runner-local even when executions move to team storage.
    delete_only("run_queue", "project_id = ?1"),
    delete_only("queue_position_locks", "project_id = ?1"),
    delete_only("queue_placement_jobs", "project_id = ?1"),
    delete_only("queue_overrides", "project_id = ?1"),
    delete_only("queue_comparisons", "project_id = ?1"),
    delete_only("queue_placements", "project_id = ?1"),
    spec("action_configs", "project_id = ?1"),
    spec("skill_configs", "project_id = ?1"),
    spec("threads", "project_id = ?1"),
    spec("tenets", "project_id = ?1"),
    spec("tenet_supersessions", "project_id = ?1"),
    spec("tenet_errata", "project_id = ?1"),
    spec("tenet_ruling_imports", "project_id = ?1"),
    spec("tenet_evidence_events", "project_id = ?1"),
    spec("tenet_evidence", "project_id = ?1"),
    owned("thread_read_positions", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("headline_read_cursors", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("thread_services", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("wake_schedules", &[owner(OwnerSet::Threads, "home_kind = 'thread' AND home_id IN {ids}")]),
    owned("wake_conditions", &[owner(OwnerSet::Threads, "home_kind = 'thread' AND home_id IN {ids}")]),
    spec("camps", "project_id = ?1"),
    spec("issues", "project_id = ?1"),
    spec("main_incident_budget", "project_id = ?1"),
    spec("main_incidents", "project_id = ?1"),
    spec("main_incident_evidence", "project_id = ?1"),
    spec("image_refs", "project_id = ?1"),
    delete_only("attachments", "project_id = ?1 OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)"),
    split_scope(
        "comments",
        "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)",
        "issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)",
    ),
    spec("doc_references", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("issue_labels", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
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
    spec("replay_comparisons", "project_id = ?1"),
    spec("artifact_content", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1)) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("artifacts", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("job_artifact_inputs", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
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
    spec("turns", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    // Owed resolution cleanups travel with what they are owed for: an issue
    // entry with its issue, a calls entry with its turn.
    spec("resolution_cleanups", concat!("(kind = 'issue' AND subject_id IN (SELECT id FROM issues WHERE project_id = ?1)) OR (kind = 'calls' AND subject_id IN (SELECT id FROM turns WHERE run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")))")),
    spec("provider_limit_holds", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    // Swept through the counted seams in `sweep_shared_half`, which keep the
    // skyline watermarks exact in the transaction that removes the rows.
    spec("events", PROJECT_EVENTS_WHERE),
    spec("prompts", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    spec("permission_requests", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    // Messages to the operator before their delivery rows, which this sweep
    // reaches in reverse: a row of kind `operator` belongs to the project its
    // message does, whichever job sent it.
    delete_only("operator_messages", "project_id = ?1"),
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
    delete_only("run_batch_adopted_outcomes", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    delete_only("run_batch_detached", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    delete_only("agent_waits", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1) OR session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    // Cache revisions belong to the source database clock. Destination event
    // and vibe inserts build fresh summaries; never copy the cache or the
    // FK-free watermark/journal tables. Source tombstones must survive sweeps
    // so a later reuse of a session id cannot match an earlier watermark.
    delete_only("session_skyline_cache", "session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR chat_id IN (SELECT id FROM runs WHERE project_id = ?1))"),
    spec("resource_surfacings", "session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("execution_trigger_sources", "source_job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR triggered_execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("merge_requests", "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    delete_only("human_base_merge_policy_events", "project_id = ?1"),
    delete_only("merge_attempt_events", "project_id = ?1 OR merge_request_id IN (SELECT id FROM merge_requests WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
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
    split_scope(
        "messages",
        "channel_id = ?1 OR channel_id IN (SELECT id FROM issues WHERE project_id = ?1) OR sender_run_id IN (SELECT id FROM runs WHERE project_id = ?1) OR id IN (SELECT message_id FROM message_recipients WHERE recipient_job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR recipient_run_id IN (SELECT id FROM runs WHERE project_id = ?1))",
        "channel_id = ?1 OR channel_id IN (SELECT id FROM issues WHERE project_id = ?1) OR channel_id IN (SELECT id FROM threads WHERE project_id = ?1) OR sender_run_id IN (SELECT id FROM runs WHERE project_id = ?1) OR id IN (SELECT message_id FROM message_recipients WHERE recipient_job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR recipient_run_id IN (SELECT id FROM runs WHERE project_id = ?1))",
    ),
    spec("queued_messages", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("search_outbox", "source_id = ?1 OR source_id IN (SELECT id FROM issues WHERE project_id = ?1) OR source_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR source_id IN (SELECT id FROM runs WHERE project_id = ?1) OR source_id IN (SELECT id FROM events WHERE run_id IN (SELECT id FROM runs WHERE project_id = ?1))"),
    delete_only("check_result_observations", "project_id = ?1"),
    // Delete pending sources before observations so project removal bypasses their retention guard.
    spec("main_incident_sources", "project_id = ?1"),
    delete_only("check_requests", "project_id = ?1"),
    delete_only("check_test_results", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    delete_only("check_observation_relabels", "project_id = ?1 OR observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    delete_only("check_deferred_tests", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    delete_only("check_observation_passes", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    delete_only("check_test_roster", "project_id = ?1"),
    delete_only("check_audit_findings", "observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    delete_only("compile_facts", "project_id = ?1"),
    delete_only("check_result_commit_aliases", "project_id = ?1 OR source_observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    delete_only("check_result_cache", "project_id = ?1 OR source_observation_id IN (SELECT id FROM check_result_observations WHERE project_id = ?1)"),
    delete_only("codemap_cache", "project_id = ?1"),
    delete_only("jj_reconcile_intents", "project_id = ?1"),
    delete_only("jj_reconcile_items", "intent_id IN (SELECT id FROM jj_reconcile_intents WHERE project_id = ?1)"),
    delete_only("jj_reconcile_incoming_files", "intent_id IN (SELECT id FROM jj_reconcile_intents WHERE project_id = ?1)"),
    delete_only("jj_reconcile_quarantines", "project_id = ?1"),
    delete_only("branch_advance_acceptances", "project_id = ?1"),
    delete_only("jj_branch_recoveries", "project_id = ?1"),
    delete_only("branch_catch_up_modes", "project_id = ?1"),
    delete_only("branch_catch_up_events", "project_id = ?1"),
    delete_only("replay_cost_samples", "project_id = ?1"),
    delete_only("replay_timeout_blockers", "project_id = ?1"),
    delete_only("posts", "project_id = ?1"),
    delete_only("camp_read_cursors", "camp_id IN (SELECT id FROM camps WHERE project_id = ?1)"),
    delete_only("post_comments", "post_id IN (SELECT id FROM posts WHERE project_id = ?1)"),
    delete_only("landing_allocations", "project_id = ?1"),
    delete_only("service_log", "project_id = ?1"),
    delete_only("service_schedules", "project_id = ?1"),
];

pub(super) const fn spec(table: &'static str, where_sql: &'static str) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Direct(where_sql),
    }
}

pub(super) const fn delete_only(
    table: &'static str,
    sweep_where_sql: &'static str,
) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Direct(sweep_where_sql),
    }
}

/// A private-lineage entry whose rows are addressed through shared-lineage id
/// sets.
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

const fn split_scope(
    table: &'static str,
    _copy_where_sql: &'static str,
    sweep_where_sql: &'static str,
) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Direct(sweep_where_sql),
    }
}

impl TableCopySpec {
    /// The predicate to use when this entry's rows and every id set it addresses
    /// them through are in the same database.
    pub(super) fn local_where_sql(&self) -> String {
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

/// Sweep every row belonging to `project_id`, plus any channel surfaces keyed
/// by `project_key`.
pub(crate) async fn sweep_project_with_route(
    db: &LocalDb,
    project_id: &str,
    project_key: Option<&str>,
) -> Result<(), DbError> {
    let project_id = project_id.to_string();
    let project_key = project_key.map(cairn_uri::canonical_project);
    db.write(|conn| {
        let project_id = project_id.clone();
        let project_key = project_key.clone();
        Box::pin(async move {
            if let Some(project_key) = project_key.as_deref() {
                sweep_channel_surfaces(conn, project_key).await?;
            }
            sweep_project_rows(conn, project_id.as_str()).await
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
    conn.execute("UPDATE jobs SET current_turn_id = NULL, resume_session_id = NULL, turn_end_check_attempt_id = NULL WHERE project_id = ?1", (project_id,)).await?;
    conn.execute("UPDATE turns SET predecessor_id = NULL WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1)", (project_id,)).await?;
    conn.execute("UPDATE sessions SET replaced_by_id = NULL, parent_session_id = NULL WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1)", (project_id,)).await?;
    conn.execute("UPDATE artifacts SET parent_version_id = NULL WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1)", (project_id,)).await?;
    for spec in COPY_ORDER.iter().rev() {
        if spec.table == "projects" || spec.table == "labels" {
            continue;
        }
        let where_sql = spec.local_where_sql();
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
    use std::collections::HashSet;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use async_trait::async_trait;
    use cairn_db::storage::skyline_watermarks::{record_event_insert, record_vibe_change};
    use tempfile::tempdir;

    use super::*;
    use crate::channels::discord::{DiscordApi, DiscordGuildPermissions, DiscordRemoteChannel};
    use crate::channels::discord_surfaces::DiscordSurfaceReconciler;
    use crate::storage::{MigrationRunner, RowExt, TURSO_MIGRATIONS};

    pub(in crate::projects) async fn migrated_db(
        name: &str,
        migrations: Vec<crate::storage::Migration>,
    ) -> LocalDb {
        let temp = tempdir().unwrap();
        let path = temp.keep().join(name);
        let db = LocalDb::open(path).await.unwrap();
        MigrationRunner::new(migrations).run(&db).await.unwrap();
        db
    }

    #[derive(Default)]
    struct CountingDiscordApi {
        calls: AtomicUsize,
    }

    impl CountingDiscordApi {
        fn called(&self) {
            self.calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl DiscordApi for CountingDiscordApi {
        async fn inspect_guild_permissions(
            &self,
            _guild_id: u64,
        ) -> Result<DiscordGuildPermissions, String> {
            self.called();
            Ok(DiscordGuildPermissions {
                manage_channels: true,
                manage_threads: true,
                manage_messages: true,
                send_messages_in_threads: true,
            })
        }

        async fn inspect_channel(&self, channel_id: u64) -> Result<DiscordRemoteChannel, String> {
            self.called();
            Ok(DiscordRemoteChannel {
                channel_id,
                parent_id: None,
                topic: None,
                archived: false,
                locked: false,
            })
        }

        async fn find_channel_by_marker(
            &self,
            _guild_id: u64,
            _marker: &str,
        ) -> Result<Option<DiscordRemoteChannel>, String> {
            self.called();
            Ok(None)
        }

        async fn create_category(
            &self,
            _guild_id: u64,
            _name: &str,
            _marker: &str,
        ) -> Result<u64, String> {
            self.called();
            Ok(1)
        }

        async fn create_text_channel(
            &self,
            _guild_id: u64,
            _parent_id: u64,
            _name: &str,
            _marker: &str,
        ) -> Result<u64, String> {
            self.called();
            Ok(2)
        }

        async fn send_message(&self, _channel_id: u64, _body: &str) -> Result<u64, String> {
            self.called();
            Ok(3)
        }

        async fn create_public_thread(
            &self,
            _channel_id: u64,
            _seed_message_id: u64,
            _name: &str,
        ) -> Result<u64, String> {
            self.called();
            Ok(4)
        }

        async fn edit_message(
            &self,
            _channel_id: u64,
            _message_id: u64,
            _body: &str,
        ) -> Result<(), String> {
            self.called();
            Ok(())
        }

        async fn set_thread_archived(
            &self,
            _channel_id: u64,
            _archived: bool,
        ) -> Result<(), String> {
            self.called();
            Ok(())
        }

        async fn lock_thread(&self, _channel_id: u64) -> Result<(), String> {
            self.called();
            Ok(())
        }
    }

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
    async fn routed_delete_sweeps_channel_state_and_quiets_discord() {
        let db =
            Arc::new(migrated_db("project-delete-channels.db", TURSO_MIGRATIONS.to_vec()).await);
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

        crate::projects::crud::delete_db(&db, "project-delete")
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
        assert!(crate::channels::discord_surfaces::list_due(&db, 2)
            .await
            .unwrap()
            .is_empty());

        let api = Arc::new(CountingDiscordApi::default());
        let reconciler = DiscordSurfaceReconciler::new(db, api.clone());
        assert_eq!(reconciler.reconcile_due(2).await.unwrap(), 0);
        assert_eq!(api.calls.load(Ordering::SeqCst), 0);
    }

    /// A pending delivery row of a message to the operator goes with its
    /// project even when the job named on it is not the project's, so no row
    /// outlives its message to be sent unattributed. Another project's row
    /// stays.
    #[tokio::test]
    async fn routed_delete_sweeps_operator_delivery_rows_by_their_message() {
        let db =
            Arc::new(migrated_db("project-delete-operator.db", TURSO_MIGRATIONS.to_vec()).await);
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

        crate::projects::crud::delete_db(&db, "project-delete")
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
        let db = migrated_db(
            "project-delete-fk-enforcement.db",
            TURSO_MIGRATIONS.to_vec(),
        )
        .await;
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

    #[tokio::test]
    async fn channel_key_manifest_covers_project_key_columns() {
        let db = migrated_db("channel-key-coverage.db", TURSO_MIGRATIONS.to_vec()).await;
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
