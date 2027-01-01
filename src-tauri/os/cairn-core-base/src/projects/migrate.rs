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

pub(super) const CHANNEL_KEY_ADDRESSED: &[KeyAddressedSpec] = &[
    KeyAddressedSpec {
        table: "channel_state_card",
        sweep_where_sql: "project_key = ?1",
    },
    KeyAddressedSpec {
        table: "route_decision_feedback",
        sweep_where_sql: "project_key = ?1",
    },
    KeyAddressedSpec {
        table: "channel_conversation_binding",
        sweep_where_sql: "target_uri = 'cairn://p/' || ?1 OR substr(target_uri, 1, length(?1) + 11) = 'cairn://p/' || ?1 || '/'",
    },
    KeyAddressedSpec {
        table: "channel_inbound",
        sweep_where_sql: "target_uri = 'cairn://p/' || ?1 OR substr(target_uri, 1, length(?1) + 11) = 'cairn://p/' || ?1 || '/'",
    },
    // WHY: parent_surface_id is a self-reference with no ON DELETE action and row order is
    // unspecified, so each level is deleted in its own statement.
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
    KeyAddressedSpec {
        table: "project_library_trust",
        sweep_where_sql: "lower(project_key) = ?1",
    },
];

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

    pub(super) fn select_ids_sql(self) -> String {
        let spec = COPY_ORDER
            .iter()
            .find(|spec| spec.table == self.table())
            .expect("every OwnerSet names a COPY_ORDER table");
        format!("SELECT id FROM {} WHERE {}", self.table(), spec.where_sql())
    }
}

const IDS_MARKER: &str = "{ids}";

#[derive(Debug, Clone, Copy)]
enum Addressing {
    Owner(OwnerSet),
    Project,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct OwnerClause {
    addressing: Addressing,
    sql: &'static str,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum SweepPredicate {
    Direct(&'static str),
    Owned(&'static [OwnerClause]),
}

#[derive(Debug, Clone)]
pub(super) struct TableCopySpec {
    pub(super) table: &'static str,
    pub(super) sweep: SweepPredicate,
}

macro_rules! project_jobs_where {
    () => {
        "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"
    };
}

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

pub(super) const COPY_ORDER: &[TableCopySpec] = &[
    spec("projects", "id = ?1"),
    spec("labels", "1 = 0"),
    spec("run_queue", "project_id = ?1"),
    spec("queue_position_locks", "project_id = ?1"),
    spec("queue_placement_jobs", "project_id = ?1"),
    spec("queue_overrides", "project_id = ?1"),
    spec("queue_comparisons", "project_id = ?1"),
    spec("queue_placements", "project_id = ?1"),
    // WHY: their parent queue_decisions names no project and outlives this sweep, so these ledgers
    // key the project directly.
    spec("queue_seat_losses", "project_id = ?1"),
    spec("queue_thread_pressure", "project_id = ?1"),
    spec("queue_unseated_wakes", "project_id = ?1"),
    spec("queue_turn_stop_outbox", "project_id = ?1"),
    spec("queue_turn_stops", "project_id = ?1"),
    spec("action_configs", "project_id = ?1"),
    spec("skill_configs", "project_id = ?1"),
    spec("threads", "project_id = ?1"),
    // WHY: bucket keys are RESTRICT, so the reverse walk deletes uploads and objects before buckets
    // and buckets before threads. The install-scoped bucket_blobs is no project's and stays for GC.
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
    spec("tenet_governs", "project_id = ?1"),
    spec("tenet_boundaries", "project_id = ?1"),
    spec("tenet_ruling_imports", "project_id = ?1"),
    spec("tenet_evidence_events", "project_id = ?1"),
    spec("tenet_evidence", "project_id = ?1"),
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
    owned("thread_tools", &[owner(OwnerSet::Threads, "thread_id IN {ids}")]),
    owned("wake_schedules", &[owner(OwnerSet::Threads, "home_kind = 'thread' AND home_id IN {ids}")]),
    owned("wake_conditions", &[owner(OwnerSet::Threads, "home_kind = 'thread' AND home_id IN {ids}")]),
    spec("issues", "project_id = ?1"),
    spec("issue_edit_provenance", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("roadmaps", "project_id = ?1"),
    spec("roadmap_slices", "roadmap_id IN (SELECT id FROM roadmaps WHERE project_id = ?1)"),
    spec("roadmap_slice_dependencies", "slice_id IN (SELECT id FROM roadmap_slices WHERE roadmap_id IN (SELECT id FROM roadmaps WHERE project_id = ?1))"),
    spec("roadmap_slice_issues", "slice_id IN (SELECT id FROM roadmap_slices WHERE roadmap_id IN (SELECT id FROM roadmaps WHERE project_id = ?1))"),
    spec("issue_criteria", "project_id = ?1"),
    spec("main_incident_budget", "project_id = ?1"),
    spec("main_incidents", "project_id = ?1"),
    spec("main_incident_fixes", "project_id = ?1"),
    spec("main_incident_evidence", "project_id = ?1"),
    spec("executor_leases", "holder_project_id = ?1"),
    spec("image_refs", "project_id = ?1"),
    spec("attachments", "project_id = ?1 OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)"),
    spec(
        "comments",
        "issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)",
    ),
    spec("doc_references", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    spec("issue_labels", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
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
    owned("remote_lifecycle_actions", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("node_tools", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("tenet_launch_lookups", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("tenet_launch_candidates", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("skill_launch_lookups", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("skill_launch_candidates", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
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
    spec("resolution_cleanups", concat!("(kind = 'issue' AND subject_id IN (SELECT id FROM issues WHERE project_id = ?1)) OR (kind = 'calls' AND subject_id IN (SELECT id FROM turns WHERE run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")))")),
    spec("provider_limit_holds", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))) OR run_id IN (SELECT id FROM runs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("events", PROJECT_EVENTS_WHERE),
    spec("prompts", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    spec("permission_requests", concat!("run_id IN (", project_runs!(), ") OR job_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), ")")),
    spec("operator_messages", "project_id = ?1"),
    owned("channel_outbound", &[owner(OwnerSet::Jobs, "job_id IN {ids}"), direct("binding_ref IN (SELECT 'operator:' || id FROM operator_messages WHERE project_id = ?1)")]),
    // WHY: terminal ask rows whose prompt was already pruned are deliberately unreachable; they are
    // inert, and live ones keep the prompt or permission request they are swept through.
    owned("channel_ask_resolution", &[owner(OwnerSet::Prompts, "action_ref IN {ids}"), owner(OwnerSet::PermissionRequests, "action_ref IN {ids}")]),
    owned("channel_ask_action", &[owner(OwnerSet::Prompts, "action_ref IN {ids}"), owner(OwnerSet::PermissionRequests, "action_ref IN {ids}")]),
    // WHY: run_id alone. Both writers take it from the event's run, and Turso tests `IN (subquery)`
    // membership by scanning the list, which here would be every event id the project has.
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
    owned("job_skyline_vibe_mutations", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("job_skyline_cache", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    spec("session_skyline_cache", "session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR chat_id IN (SELECT id FROM runs WHERE project_id = ?1))"),
    spec("resource_surfacings", "session_id IN (SELECT id FROM sessions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("execution_trigger_sources", "source_job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR triggered_execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("merge_requests", "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("pr_submissions", "merge_request_id IN (SELECT id FROM merge_requests WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("human_base_merge_policy_events", "project_id = ?1"),
    spec("base_merge_authority_events", "project_id = ?1"),
    spec("merge_attempt_events", "project_id = ?1 OR merge_request_id IN (SELECT id FROM merge_requests WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("action_runs", "project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1) OR parent_job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("pr_publish_attempts", "action_run_id IN (SELECT id FROM action_runs WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR execution_id IN (SELECT id FROM executions WHERE project_id = ?1) OR parent_job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("pr_node_port_fires", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    spec("wake_subscriptions", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("suppressed_wakes", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR subscription_id IN (SELECT id FROM wake_subscriptions WHERE job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("todos", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("workflow_progress", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("attention_pushes", "recipient IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("delivery_receipts", "project_id = ?1 OR (recipient_kind = 'thread' AND recipient_id IN (SELECT id FROM threads WHERE project_id = ?1)) OR (recipient_kind = 'job' AND recipient_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    spec("attention_read_cursors", "recipient IN (SELECT id FROM jobs WHERE project_id = ?1) OR source IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    spec("event_read_tokens", concat!("event_id IN (SELECT id FROM events WHERE run_id IN (", project_runs!(), "))")),
    spec("event_vibes", concat!("event_id IN (SELECT id FROM events WHERE run_id IN (", project_runs!(), "))")),
    // WHY: the messages predicate finds a project's directs through these rows, and no foreign key
    // orders the two tables, so recipients come first and outlive the reverse sweep of messages.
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
    spec("instinct_shadow_predictions", "project_id = ?1"),
    spec("living_impact_edges", "project_id = ?1"),
    // WHY: main_incident_source_retention_guard silently keeps an observation a pending source names,
    // so the reverse walk deletes sources first.
    spec("main_incident_sources", "project_id = ?1"),
    // WHY: pins and owner edges reference their payload with no delete action, so the reverse walk
    // releases every edge before its payload.
    spec("check_transport_payloads", "project_id = ?1"),
    spec("check_transport_pins", "project_id = ?1"),
    spec("check_requests", "project_id = ?1"),
    spec("check_request_payloads", "request_id IN (SELECT id FROM check_requests WHERE project_id = ?1)"),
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
    spec("post_comments", "post_id IN (SELECT id FROM posts WHERE project_id = ?1)"),
    spec("landing_allocations", "project_id = ?1"),
    spec("landing_head_seals", "project_id = ?1"),
    spec("service_log", "project_id = ?1"),
    spec("service_schedules", "project_id = ?1"),
    // WHY: no foreign key reaches these ledgers, so no cascade clears them. They come last so the
    // reverse walk clears them before the issues, jobs, runs and sessions their predicates select
    // through.
    spec("config_disables", "project_id = ?1"),
    spec("execution_queue", "project_id = ?1"),
    spec("executor_preparation_refusals", "project_id = ?1"),
    spec("held_publications", "project_id = ?1"),
    spec("ingress_endpoints", "project_id = ?1"),
    spec("ingress_events", "project_id = ?1"),
    spec("project_linear_connections", "project_id = ?1"),
    spec("linear_sessions", "project_id = ?1"),
    spec("linear_inbound", "project_id = ?1"),
    spec("linear_outbound", "project_id = ?1"),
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
    owned("tool_calls", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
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
    spec("operator_notification_dismissals", "project_id = ?1"),
    spec("operator_upgrade_notices", "project_id = ?1"),
    spec("page_calls", "project_id = ?1"),
    spec("history_tier", concat!("(kind = 'execution' AND owner_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))) OR (kind = 'thread_range' AND owner_id IN (SELECT id FROM jobs WHERE ", project_jobs_where!(), "))")),
    spec("history_tier_runs", concat!("run_id IN (", project_runs!(), ")")),
    owned("history_tier_sessions", &[owner(OwnerSet::Sessions, "session_id IN {ids}")]),
    // WHY: publication_legs reference publications with no ON DELETE action, so legs follow their
    // publication here and leave before it.
    spec("publications", "project_id = ?1"),
    spec("publication_legs", "publication_id IN (SELECT id FROM publications WHERE project_id = ?1)"),
];

#[cfg(all(test, feature = "test-utils"))]
const SWEEP_EXCLUDED: &[(&str, &str)] = &[
    ("search_reads", "install-local search telemetry and kept searches, evicted after 30 days together with their search_results (which have no foreign key to it, so sweeping it alone would orphan them)"),
    ("issue_endorsements", "ended stamps retain endorsement history; sweep_project_with_route releases deleted targets and thread pools before sweeping their owners"),
    ("issue_endorsement_events", "immutable endorsement audit, including the release events written before project deletion"),
    ("request_requesters", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_waiting", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_attempts", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_scratch_snapshot_blobs", "install-local scratch pins owned by accepted attempts; released by blob GC after settlement"),
    ("request_attempt_members", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_chains", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_attempt_carries", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("request_report_receipts", "install-local operator authorization evidence, which must not be deleted with a project"),
    ("authorization_events", "the append-only authorization journal: install-local evidence, and request_attempts holds a key into it with no delete action"),
    ("object_grant_events", "install-local object grant evidence, keyed by request rather than project and evicted after 14 days"),
    ("grant_uses", "install-local evidence of each run citing a standing grant, kept as security evidence that must not be deleted with a project"),
    ("upstream_contribution_fork_pushes", "install-local evidence of what an operator-accepted `open` act put on the fork, kept with the request it served"),
    ("upstream_contribution_drafts", "install-local: the agent draft an `open`, `update` or `comment` request rendered, keyed by request only and kept with the request, which is not deleted with a project"),
    ("upstream_contribution_field_supplies", "install-local operator authorization evidence (field text, principal, appearance, verification) that an `open`, `update` or `comment` acceptance names as authors; kept with the request, which is not deleted with a project"),
    ("upstream_contribution_stack_choices", "install-local: the operator's stack or wait choice an `open` acceptance binds, keyed by request only and kept with the request, which is not deleted with a project"),
    ("outbound_calls", "install-local egress evidence retained independently of the originating run and expired by retention"),
    ("job_skyline_watermarks", "a removed job's mutation identity survives a sweep"),
    ("session_skyline_watermarks", "source tombstones must outlive a sweep, so a reused session id cannot match an earlier watermark"),
    ("skyline_vibe_mutations", "source tombstones must outlive a sweep, so a reused session id cannot match an earlier watermark"),
    ("main_cadence_interruptions", "this runner's own cancelled main-cadence pass, consumed and deleted by its next boot"),
    ("turn_end_tails_owed", "this runner's turn-end tails not yet run, deleted as each ends and replayed or dropped by its next boot"),
    ("main_cadence_restart_streaks", "this runner's restart history for one main-cadence lane, cleared by the lane's next complete run"),
    ("check_lane_adoptions", "this runner's claim on a remote check attempt, settled by the granting runner at boot"),
    ("check_lane_adoption_waiters", "waiters on one of this runner's adoption claims, deleted with the claim"),
    ("node_scratches", "closed with the project's nodes by execution teardown (node_scratch::lifecycle::close_for_project) before the sweep runs"),
    ("node_scratch_manifests", "scratch closure retires the manifest before the project sweep"),
    ("node_scratch_blob_refs", "scratch closure releases head references before the project sweep"),
    ("bucket_projection_pins", "active batch pins end on settlement or expiry"),
    ("node_scratch_blob_pins", "scratch closure releases session pins; active streams keep their pins until release or expiry"),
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

pub(super) const fn owned(table: &'static str, clauses: &'static [OwnerClause]) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Owned(clauses),
    }
}

pub(super) const fn owner(set: OwnerSet, sql: &'static str) -> OwnerClause {
    OwnerClause {
        addressing: Addressing::Owner(set),
        sql,
    }
}

pub(super) const fn direct(sql: &'static str) -> OwnerClause {
    OwnerClause {
        addressing: Addressing::Project,
        sql,
    }
}

impl TableCopySpec {
    pub(super) fn where_sql(&self) -> String {
        match self.sweep {
            SweepPredicate::Direct(sql) => sql.to_string(),
            SweepPredicate::Owned(clauses) => clauses
                .iter()
                .map(|clause| match clause.addressing {
                    Addressing::Project => clause.sql.to_string(),
                    Addressing::Owner(set) => clause
                        .sql
                        .replace(IDS_MARKER, &format!("({})", set.select_ids_sql())),
                })
                .collect::<Vec<_>>()
                .join(" OR "),
        }
    }
}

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
    let released = db
        .write(|conn| {
            let project_id = project_id.clone();
            let project_key = project_key.clone();
            let device_id = device_id.clone();
            Box::pin(async move {
                sweep_project(conn, &project_id, project_key.as_deref(), &device_id, now).await
            })
        })
        .await?;
    if let Err(error) = super::thread_objects::drop_retired(db).await {
        log::warn!(
            "project {project_id} is deleted, but its threads' tables could not be dropped yet; the next boot retries: {error}"
        );
    }
    Ok(released)
}

async fn sweep_project(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    project_key: Option<&str>,
    device_id: &str,
    now: i64,
) -> Result<bool, DbError> {
    let mut rows = conn
        .query("SELECT id FROM issues WHERE project_id=?1", (project_id,))
        .await?;
    let mut issues = Vec::new();
    while let Some(row) = rows.next().await? {
        issues.push(row.text(0)?);
    }
    drop(rows);
    let mut released = 0;
    for id in issues {
        released +=
            crate::issues::endorsement::release_for_issue(conn, &id, "deleted", now, device_id)
                .await?;
    }
    let mut rows = conn
        .query("SELECT id FROM threads WHERE project_id=?1", (project_id,))
        .await?;
    let mut threads = Vec::new();
    while let Some(row) = rows.next().await? {
        threads.push(row.text(0)?);
    }
    drop(rows);
    for id in &threads {
        released += crate::issues::endorsement::release_for_thread(
            conn,
            id,
            "thread_deleted",
            now,
            device_id,
        )
        .await?;
    }
    if let Some(project_key) = project_key {
        sweep_channel_surfaces(conn, project_key).await?;
    }
    super::thread_objects::retire(conn, &threads).await?;
    sweep_project_rows(conn, project_id).await?;
    Ok(released > 0)
}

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
    conn.execute("UPDATE tenets SET parent_tenet_id = NULL, subtree_review_cause_tenet_id = NULL, placed_by_thread_id = NULL WHERE project_id = ?1", (project_id,)).await?;
    for spec in COPY_ORDER.iter().rev() {
        // WHY: thread_intent refuses direct deletion while its thread lives; the thread's cascade removes it.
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
            "jobs" => {
                cairn_db::storage::skyline_watermarks::retire_job_skyline_watermarks(
                    conn,
                    &format!("SELECT id FROM jobs WHERE {where_sql}"),
                    project_id,
                )
                .await?;
                conn.execute(&format!("DELETE FROM jobs WHERE {where_sql}"), bound())
                    .await
                    .map(drop)
                    .map_err(DbError::from)
            }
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
              VALUES (102, '1', 'thread_channel', '{project_key}', 'cairn://p/{project_key}/t/general', 101, 1);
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
                     ('inbound-thread-{project_key}', 'discord', 'operator', 'hello', 1, 'discord:1/102', 'cairn://p/{project_key}/t/general', 'structural');
            INSERT INTO route_decision_feedback(project_key, event_id, route_id, decision_node, question, source, recipient_thread, outcome, addresses_from, event_at, swept_at)
              VALUES ('{project_key}', 1, 'ambient-channel', 'pick', 'thread', 'channel_message', 'cairn://p/{project_key}/t/general', 'admitted', 'firings', 1, 1),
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
            INSERT INTO check_request_payloads(request_id, slot, payload_json)
              VALUES ('recorded-handle-delete', 'outcome', '{}');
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
            INSERT INTO base_merge_authority_events(event_id, project_id, prior_authority, authority, actor_principal_json, appearance_snapshot_json, created_at)
              VALUES ('merge-authority-event-delete', 'project-delete', 'agents', 'operator', '{}', '{}', 1);
            INSERT INTO posts(project_id, content, author_principal_json, appearance_snapshot_json)
              VALUES ('project-delete', 'post', '{}', '{}');
            INSERT INTO post_comments(post_id, content, author_principal_json, appearance_snapshot_json)
              VALUES ((SELECT id FROM posts WHERE project_id = 'project-delete'), 'comment', '{}', '{}');
            INSERT INTO comments(id, thread_id, content, source, created_at)
              VALUES ('comment-delete', 'thread-delete', 'comment', 'user', 1);
            INSERT INTO thread_read_positions(thread_id, acknowledged_event_rowid, updated_at)
              VALUES ('thread-delete', 0, 1);
            INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, status, origin, proposer_principal_json, created_at, updated_at)
              VALUES ('tenet-delete', 'project-delete', 1, 'thread-delete', 'q', 'proposed', 'standing', '{"kind":"agent","node":"cairn://p/delete/t/thread-delete","run_id":null}', 1, 1);
            INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, status, origin, proposer_principal_json, created_at, updated_at, parent_tenet_id, placed_at, placed_by_thread_id, needs_subtree_review_at, subtree_review_cause_tenet_id)
              VALUES ('tenet-delete-child', 'project-delete', 2, 'thread-delete', 'c', 'proposed', 'standing', '{"kind":"agent","node":"cairn://p/delete/t/thread-delete","run_id":null}', 1, 1, 'tenet-delete', 1, 'thread-delete', 1, 'tenet-delete');
            UPDATE tenets SET parent_tenet_id = 'tenet-delete-child' WHERE id = 'tenet-delete';
            INSERT INTO tenet_governs(tenet_id, project_id, kind, target, position)
              VALUES ('tenet-delete', 'project-delete', 'crate', 'cairn-core', 0);
            INSERT INTO tenet_boundaries(tenet_a_id, tenet_b_id, project_id, created_at)
              VALUES ('tenet-delete', 'tenet-delete-child', 'project-delete', 1);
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
        // WHY: in the batch above, base_commit would share a literal with `INSERT INTO jobs` and trip
        // cairn-db's jobs.base_commit reach guard as a read of the jobs row.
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

        // WHY: run-issue-only has no project_id, so a sweep by project alone would leave its events to
        // the runs cascade, which no counter sees.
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

    #[tokio::test]
    async fn routed_delete_sweeps_operator_delivery_rows_by_their_message() {
        let db = Arc::new(migrated_test_db("project-delete-operator.db").await);
        seed_complete_project_graph(&db).await;
        db.execute_batch(
            r#"
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('project-kept', 'ws-delete', 'Kept', 'KEPT', '/tmp/kept', 1, 1);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES ('m-delete', 'project-delete', 'cairn://p/delete/t/thread', 'job-elsewhere', 'imessage', 'Ship it?', 1),
                     ('m-kept', 'project-kept', 'cairn://p/kept/t/thread', 'job-elsewhere', 'imessage', 'Ship it?', 1);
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

    use crate::projects::ownership::OWNER_COLUMNS;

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

    pub(in crate::projects) async fn project_owned_tables(db: &LocalDb) -> BTreeSet<String> {
        let mut columns = std::collections::BTreeMap::new();
        for table in schema_tables(db).await {
            let names = db
                .query_all(
                    format!("SELECT name FROM pragma_table_info('{table}')"),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            columns.insert(table, names);
        }
        let references: Vec<(String, String)> = foreign_keys(db)
            .await
            .into_iter()
            .map(|key| (key.child, key.parent))
            .collect();
        let runtime: Vec<String> = columns
            .keys()
            .filter(|table| crate::storage::retention::is_thread_namespace(table))
            .cloned()
            .collect();
        let mut owned = crate::projects::ownership::project_owned(&columns, &references);
        owned.extend(runtime);
        owned
    }

    pub(in crate::projects) async fn registered_thread_tables(db: &LocalDb) -> HashSet<String> {
        db.read(|conn| {
            Box::pin(async move {
                let mut projects = Vec::new();
                let mut rows = conn.query("SELECT id FROM projects", ()).await?;
                while let Some(row) = rows.next().await? {
                    projects.push(row.text(0)?);
                }
                drop(rows);
                let mut tables = HashSet::new();
                for project in projects {
                    let objects =
                        crate::projects::thread_objects::inventory(conn, &project).await?;
                    tables.extend(
                        objects
                            .iter()
                            .filter(|object| object.kind == "table")
                            .map(|object| crate::storage::retention::thread_object_name(object.n)),
                    );
                }
                Ok(tables)
            })
        })
        .await
        .unwrap()
    }

    pub(in crate::projects) async fn seed_thread_objects(db: &LocalDb) {
        db.execute_batch(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project-kept', 'ws-delete', 'Kept', 'KEPT', '/tmp/kept', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('thread-kept', 'project-kept', 'thread', 1, 1);
             INSERT INTO thread_objects(n, thread_id, kind, name, of_table) VALUES
               (1, 'thread-delete', 'table', 'notes', NULL),
               (2, 'thread-kept', 'table', 'notes', NULL),
               (3, 'thread-delete', 'table', 'tags', NULL),
               (4, 'thread-delete', 'index', 'by_body', 1),
               (5, 'thread-delete', 'view', 'bodies', NULL),
               (6, 'thread-delete', 'trigger', 'stamp', 1),
               (7, 'thread-delete', 'table', 'shadow', NULL),
               (8, 'thread-kept', 'index', 'by_body', 2),
               (10, 'thread-delete', 'table', 'categories', NULL);
             CREATE TABLE thread_obj_1(id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT, job_id TEXT);
             CREATE TABLE thread_obj_2(id INTEGER PRIMARY KEY, body TEXT);
             CREATE TABLE thread_obj_3(id INTEGER PRIMARY KEY, note INTEGER NOT NULL REFERENCES thread_obj_1(id) ON DELETE RESTRICT,
               parent INTEGER REFERENCES thread_obj_3(id));
             ALTER TABLE thread_obj_1 ADD COLUMN tag INTEGER REFERENCES thread_obj_3(id);
             CREATE UNIQUE INDEX thread_obj_4 ON thread_obj_1(body);
             CREATE VIEW thread_obj_5 AS SELECT body FROM thread_obj_1;
             CREATE TABLE thread_obj_7(rowid TEXT, body);
             CREATE INDEX thread_obj_8 ON thread_obj_2(body);
             CREATE TABLE thread_obj_10(id INTEGER PRIMARY KEY,
               parent INTEGER REFERENCES thread_obj_10(id) ON DELETE RESTRICT);
             INSERT INTO thread_obj_10 VALUES (1, NULL), (2, 1), (3, 2);
             INSERT INTO thread_obj_1(id, body) VALUES (1, 'ours'), (2, 'also ours');
             INSERT INTO thread_obj_3 VALUES (1, 1, NULL), (2, 2, 1);
             UPDATE thread_obj_1 SET tag = id;
             INSERT INTO thread_obj_7(_rowid_, rowid, body) VALUES (11, 'same', X'00FF'), (29, 'same', 0.1);
             INSERT INTO thread_obj_2 VALUES (1, 'theirs');
             CREATE TRIGGER thread_obj_6 AFTER DELETE ON thread_obj_1 BEGIN
               INSERT INTO thread_obj_7(body) VALUES (OLD.body);
             END;",
        )
        .await
        .unwrap();
    }

    async fn thread_schema(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT name FROM sqlite_schema WHERE name GLOB 'thread_obj_[0-9]*' ORDER BY name",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn deleting_a_project_drops_its_threads_objects_and_no_others() {
        let db = migrated_test_db("project-delete-thread-objects.db").await;
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;

        sweep_project_by_id(&db, "project-delete", "test-device")
            .await
            .unwrap();

        assert_eq!(thread_schema(&db).await, ["thread_obj_2", "thread_obj_8"]);
        assert_eq!(count_rows(&db, "thread_object_drops").await, 0);
        assert_eq!(count_rows(&db, "thread_objects").await, 2);
        assert_eq!(
            db.query_all("SELECT body FROM thread_obj_2", (), |row| row.text(0))
                .await
                .unwrap(),
            ["theirs"]
        );
    }

    #[tokio::test]
    async fn a_failed_sweep_drops_and_records_nothing() {
        let db = migrated_test_db("project-delete-thread-rollback.db").await;
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        db.execute_batch(
            "CREATE TABLE sweep_blocker(project TEXT REFERENCES projects(id));
             INSERT INTO sweep_blocker VALUES ('project-delete');",
        )
        .await
        .unwrap();
        let before = thread_schema(&db).await;

        let error = sweep_project_by_id(&db, "project-delete", "test-device")
            .await
            .unwrap_err();

        assert!(error.to_string().contains("sweeping projects"), "{error}");
        assert_eq!(thread_schema(&db).await, before);
        assert_eq!(count_rows(&db, "thread_objects").await, 9);
        assert_eq!(count_rows(&db, "thread_object_drops").await, 0);
        assert_eq!(count_rows(&db, "thread_obj_1").await, 2);
    }

    async fn sweep_without_dropping(db: &LocalDb) {
        db.write(|conn| {
            Box::pin(sweep_project(
                conn,
                "project-delete",
                Some("delete"),
                "test-device",
                1,
            ))
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn drops_a_crash_left_owed_finish_later_and_a_mismatched_object_is_kept() {
        let db = migrated_test_db("project-delete-thread-retry.db").await;
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        sweep_without_dropping(&db).await;
        assert_eq!(count_rows(&db, "thread_object_drops").await, 7);
        assert_eq!(count_rows(&db, "thread_obj_1").await, 2);
        db.execute_batch(
            "DROP VIEW thread_obj_5;
             INSERT INTO thread_object_drops(n, kind, requested_at) VALUES (8, 'table', 1);",
        )
        .await
        .unwrap();

        let drain = || crate::projects::thread_objects::drop_retired(&db);
        assert_eq!(drain().await.unwrap(), 7);
        assert_eq!(drain().await.unwrap(), 0);
        assert_eq!(thread_schema(&db).await, ["thread_obj_2", "thread_obj_8"]);
        assert_eq!(count_rows(&db, "thread_object_drops").await, 1);
    }

    #[tokio::test]
    async fn a_table_created_while_the_sweep_runs_is_swept_too() {
        let db = Arc::new(migrated_test_db("project-delete-thread-race.db").await);
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        db.write(|conn| {
            let first = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
            let creator = db.clone();
            Box::pin(async move {
                sweep_project(conn, "project-delete", Some("delete"), "test-device", 1).await?;
                if first {
                    tokio::spawn(async move {
                        creator
                            .schema_change(
                                std::num::NonZeroUsize::MIN,
                                |conn| {
                                    Box::pin(async move {
                                        conn.execute(
                                            "INSERT INTO thread_objects(n, thread_id, kind, name)
                                             VALUES (9, 'thread-delete', 'table', 'late')",
                                            (),
                                        )
                                        .await?;
                                        conn.execute("CREATE TABLE thread_obj_9(id INTEGER)", ())
                                            .await?;
                                        Ok(())
                                    })
                                },
                                std::time::Duration::from_secs(2),
                            )
                            .await
                    })
                    .await
                    .unwrap()?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        assert!(attempts.load(std::sync::atomic::Ordering::SeqCst) > 1);

        crate::projects::thread_objects::drop_retired(&db)
            .await
            .unwrap();
        assert_eq!(thread_schema(&db).await, ["thread_obj_2", "thread_obj_8"]);
        assert_eq!(count_rows(&db, "thread_objects").await, 2);
    }

    fn swept_by_statement() -> HashSet<&'static str> {
        COPY_ORDER
            .iter()
            .map(|spec| spec.table)
            .filter(|table| !matches!(*table, "labels" | "thread_intent"))
            .chain(CHANNEL_KEY_ADDRESSED.iter().map(|spec| spec.table))
            .chain(["operator_notifications"])
            .collect()
    }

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

    async fn unswept_project_tables(db: &LocalDb) -> Vec<String> {
        let swept = swept_tables(&foreign_keys(db).await);
        let excluded: HashSet<&str> = SWEEP_EXCLUDED.iter().map(|(table, _)| *table).collect();
        let registered = registered_thread_tables(db).await;
        project_owned_tables(db)
            .await
            .into_iter()
            .filter(|table| {
                !swept.contains(table)
                    && !excluded.contains(table.as_str())
                    && !registered.contains(table)
            })
            .collect()
    }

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

        db.execute_batch(
            "CREATE TABLE sweep_canary_key(id TEXT PRIMARY KEY, project TEXT REFERENCES projects(id));
             CREATE TABLE sweep_canary_column(id TEXT PRIMARY KEY, run_id TEXT);
             CREATE TABLE sweep_canary_cascade(id TEXT PRIMARY KEY, issue TEXT REFERENCES issues(id) ON DELETE CASCADE);
             CREATE TABLE thread_obj_99(id INTEGER);",
        )
        .await
        .unwrap();
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        assert_eq!(
            unswept_project_tables(&db).await,
            ["sweep_canary_column", "sweep_canary_key", "thread_obj_99"]
        );
    }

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
        // WHY: a table rebuilt and renamed keeps the keyword column `trigger` quoted in its CHECKs.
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
            "tool_calls",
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
            "operator_upgrade_notices",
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

        assert_eq!(count_rows(&db, "check_request_payloads").await, 0);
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
