use cairn_common::ids::rekey_to_team;
use cairn_db::storage::skyline_watermarks::{
    record_event_insert, record_event_rewrite, record_vibe_change, snapshot_event,
    EventMutationSnapshot,
};
use cairn_db::turso::Value;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use uuid::Uuid;

use crate::db::DbState;
use crate::projects::crud::{get_db, insert_project_route};
use crate::services::Clock;
use crate::storage::{DbError, LocalDb, RowExt, PROJECT_REKEY_MANIFEST, TABLE_SCOPES};
use crate::CairnError;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum MoveProjectGateFailure {
    TeamNotOpen {
        team_id: String,
    },
    ProjectNotLocal {
        project_id: String,
    },
    KeyCollision {
        key: String,
        team_id: String,
    },
    NotQuiesced {
        blocking_jobs: Vec<BlockingJob>,
    },
    /// The project's archived bytes could not be copied to the team store, so
    /// moving its pointer rows would leave the team copy pointing at nothing.
    ArchiveUnavailable {
        detail: String,
    },
}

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BlockingJob {
    id: String,
    status: String,
    issue_number: Option<i64>,
    node_name: Option<String>,
}

impl BlockingJob {
    /// A short, user-facing label for one blocking item, e.g. `issue #12 · builder`
    /// or `job 1a2b3c4d (advancing)` when no issue backs it.
    fn label(&self) -> String {
        if self.status == INCIDENT_SOURCES_STATUS {
            return self
                .node_name
                .clone()
                .unwrap_or_else(|| "pending main incident sources".into());
        }
        let mut label = match self.issue_number {
            Some(number) => format!("issue #{number}"),
            None => format!("job {}", &self.id[..self.id.len().min(8)]),
        };
        if let Some(node) = &self.node_name {
            label.push_str(" · ");
            label.push_str(node);
        }
        if self.status == ADVANCING_STATUS {
            label.push_str(" (advancing)");
        }
        label
    }
}

/// Synthetic `BlockingJob::status` for an execution with undelivered DAG
/// advancement (an outbox row, not a job). Distinguishes it in the surfaced list.
const ADVANCING_STATUS: &str = "advancing";
const INCIDENT_SOURCES_STATUS: &str = "incident-sources";

impl std::fmt::Display for MoveProjectGateFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The variant name stays at the head of every message: the frontend
        // matches on it as a stable token to pick a localized sentence.
        match self {
            Self::TeamNotOpen { team_id } => {
                write!(f, "TeamNotOpen: team {team_id} is not open for syncing")
            }
            Self::ProjectNotLocal { project_id } => {
                write!(f, "ProjectNotLocal: {project_id} is already a team project")
            }
            Self::KeyCollision { key, team_id } => write!(
                f,
                "KeyCollision: team {team_id} already has a project with key {key}"
            ),
            Self::NotQuiesced { blocking_jobs } => {
                // A bare enumerated list: the frontend owns the surrounding
                // "can't move until this finishes" sentence, so restating the
                // remedy here would read redundantly once wrapped.
                let labels: Vec<String> = blocking_jobs.iter().map(BlockingJob::label).collect();
                write!(f, "NotQuiesced: {}", labels.join(", "))
            }
            Self::ArchiveUnavailable { detail } => write!(
                f,
                "ArchiveUnavailable: this project's archived history could not be copied to the team: {detail}"
            ),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum MoveProjectError {
    #[error("move rejected: {0}")]
    Gate(MoveProjectGateFailure),
    #[error(transparent)]
    Cairn(#[from] CairnError),
    #[error(transparent)]
    Db(#[from] DbError),
    #[error("{0}")]
    Internal(String),
}

pub type MoveProjectResult<T> = Result<T, MoveProjectError>;

/// Which database a manifest entry's rows physically live in.
///
/// Resolved from cairn-db's `TABLE_SCOPES`, the single declaration of lineage in
/// the codebase. The sweep derives lineage rather than restating it, so this
/// manifest stays one table list with two consumers instead of becoming a second
/// list that can drift out of agreement with the schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TableLineage {
    /// Lives in whichever database owns the project row: the private database
    /// for a local project, the team replica for a team project.
    Shared,
    /// Lives only in the per-install database, whichever database owns the
    /// project row. The team lineage is exactly the projection of the shared
    /// tables, so a team replica does not have this table at all.
    Private,
}

pub(super) fn table_lineage(table: &str) -> Result<TableLineage, DbError> {
    TABLE_SCOPES
        .iter()
        .find(|(name, _)| *name == table)
        .map(|(_, scope)| {
            if scope.lives_in_team() {
                TableLineage::Shared
            } else {
                TableLineage::Private
            }
        })
        .ok_or_else(|| {
            DbError::Internal(format!(
                "project sweep: `{table}` has no TABLE_SCOPES classification, so the \
                 database holding its rows is undeclared"
            ))
        })
}

/// A shared-lineage id set that private-lineage rows are addressed through.
///
/// Private tables name their owner with a bare id (`thread_id`, `job_id`,
/// `run_id`) and carry no `project_id`, so the only way to find their
/// project-owned rows is to ask the shared lineage which ids belong to the
/// project. For a LOCAL project both lineages are one database and that question
/// is a subquery; for a TEAM project the shared rows live in the replica while
/// the private rows stay here, so the ids are read from the replica first and
/// bound into the delete. Naming the id set — rather than writing the subquery
/// out — is what lets one predicate serve both.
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
    pub(super) const ALL: [OwnerSet; 6] = [
        OwnerSet::Threads,
        OwnerSet::Jobs,
        OwnerSet::Runs,
        OwnerSet::Sessions,
        OwnerSet::Prompts,
        OwnerSet::PermissionRequests,
    ];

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
    copy_where_sql: Option<&'static str>,
}

#[derive(Debug, Clone)]
struct DeferredReferenceUpdate {
    table: &'static str,
    column: String,
    id: String,
    value: String,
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
    spec("action_configs", "project_id = ?1"),
    spec("skill_configs", "project_id = ?1"),
    spec("threads", "project_id = ?1"),
    spec("tenets", "project_id = ?1"),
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
    spec("memories", "project_id = ?1 OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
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
    spec("memory_triage_issue_memories", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR memory_id IN (SELECT id FROM memories WHERE project_id = ?1 OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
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
    delete_only("pack_catalog", "project_id = ?1"),
    delete_only("pack_catalog_references", "project_id = ?1"),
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
        copy_where_sql: Some(where_sql),
    }
}

pub(super) const fn delete_only(
    table: &'static str,
    sweep_where_sql: &'static str,
) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Direct(sweep_where_sql),
        copy_where_sql: None,
    }
}

/// A private-lineage entry whose rows are addressed through shared-lineage id
/// sets. Never copied: nothing in the private lineage is replicated.
pub(super) const fn owned(table: &'static str, clauses: &'static [OwnerClause]) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Owned(clauses),
        copy_where_sql: None,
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
    copy_where_sql: &'static str,
    sweep_where_sql: &'static str,
) -> TableCopySpec {
    TableCopySpec {
        table,
        sweep: SweepPredicate::Direct(sweep_where_sql),
        copy_where_sql: Some(copy_where_sql),
    }
}

impl TableCopySpec {
    pub(super) fn lineage(&self) -> Result<TableLineage, DbError> {
        table_lineage(self.table)
    }

    /// The `DELETE`s this private entry issues against the per-install database.
    fn private_statements(
        &self,
        project_id: &str,
        owner_ids: &OwnerIds,
    ) -> Result<Vec<(String, Vec<Value>)>, DbError> {
        Ok(self
            .private_predicates(project_id, owner_ids)?
            .into_iter()
            .map(|(predicate, params)| {
                (
                    format!("DELETE FROM {} WHERE {predicate}", self.table),
                    params,
                )
            })
            .collect())
    }

    /// The `WHERE` predicates, with their bound values, that select this private
    /// entry's project-owned rows in the per-install database.
    ///
    /// One predicate when the id sets are readable as subqueries; one predicate
    /// per clause per chunk of bound ids when they are not, in which case a row
    /// matching two clauses is selected by both. Both expansions come from the
    /// same clause list, so what deletion and export address cannot diverge.
    pub(super) fn private_predicates(
        &self,
        project_id: &str,
        owner_ids: &OwnerIds,
    ) -> Result<Vec<(String, Vec<Value>)>, DbError> {
        let project_bind = || vec![Value::Text(project_id.to_string())];
        let sets = match owner_ids {
            OwnerIds::SameDatabase => return Ok(vec![(self.local_where_sql(), project_bind())]),
            OwnerIds::Materialized(sets) => sets,
        };
        let clauses = match self.sweep {
            // A private entry that names the project directly, or reaches its
            // rows only through other private tables, needs no translation: the
            // rows it subqueries are in this same database.
            SweepPredicate::Direct(sql) => return Ok(vec![(sql.to_string(), project_bind())]),
            SweepPredicate::Owned(clauses) => clauses,
        };
        let mut statements = Vec::new();
        for clause in clauses {
            let Some(set) = clause.owner else {
                statements.push((clause.sql.to_string(), project_bind()));
                continue;
            };
            let ids = sets.get(&set).ok_or_else(|| {
                DbError::Internal(format!(
                    "project sweep: no materialized {} ids for {}",
                    set.table(),
                    self.table
                ))
            })?;
            for chunk in ids.chunks(OWNER_ID_CHUNK) {
                let placeholders = (1..=chunk.len())
                    .map(|position| format!("?{position}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                statements.push((
                    clause.sql.replace(IDS_MARKER, &format!("({placeholders})")),
                    chunk.iter().cloned().map(Value::Text).collect(),
                ));
            }
        }
        Ok(statements)
    }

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

pub async fn move_project_to_team(
    dbs: &DbState,
    clock: &dyn Clock,
    project_id: &str,
    team_id: &str,
    live_job_ids: &HashSet<String>,
) -> MoveProjectResult<()> {
    let team_db = dbs.team_db(team_id).await.ok_or_else(|| {
        MoveProjectError::Gate(MoveProjectGateFailure::TeamNotOpen {
            team_id: team_id.to_string(),
        })
    })?;
    let local_project =
        get_db(&dbs.local, project_id)
            .await?
            .ok_or_else(|| CairnError::NotFound {
                entity: "project",
                id: project_id.to_string(),
            })?;
    if project_id.contains('~') {
        return Err(MoveProjectError::Gate(
            MoveProjectGateFailure::ProjectNotLocal {
                project_id: project_id.to_string(),
            },
        ));
    }
    let project_key = local_project.key.clone();
    let team_project_id = rekey_to_team(project_id, team_id)
        .map_err(|e| MoveProjectError::Internal(e.to_string()))?;
    if team_project_exists(&team_db, &project_key, &team_project_id).await? {
        return Err(MoveProjectError::Gate(
            MoveProjectGateFailure::KeyCollision {
                key: project_key,
                team_id: team_id.to_string(),
            },
        ));
    }
    let blocking_jobs = blocking_work(&dbs.local, project_id, live_job_ids).await?;
    if !blocking_jobs.is_empty() {
        return Err(MoveProjectError::Gate(
            MoveProjectGateFailure::NotQuiesced { blocking_jobs },
        ));
    }
    refuse_archived_history(&dbs.local, project_id).await?;

    // The objects are copied before any pointer row reaches the replica, the
    // same put-before-pointer order archival keeps. Both copies run under the
    // archival permit: a teardown, sweep, or offload page writing to this
    // project between them would hand the team a pointer to an object it was
    // never given. Archival waits out the move.
    let archival_paused = crate::archival::rewrite::ARCHIVAL_GATE
        .acquire()
        .await
        .map_err(|error| MoveProjectError::Internal(format!("archival gate closed: {error}")))?;
    let copied = copy_archived_objects(&dbs.local, &team_db, project_id).await?;
    if copied > 0 {
        log::info!(
            "move: copied {copied} archived objects of project {project_id} to team {team_id}"
        );
    }
    copy_project_graph(&dbs.local, &team_db, project_id, team_id).await?;
    drop(archival_paused);
    verify_team_prefixes(&team_db, team_id, &team_project_id).await?;
    insert_project_route(&dbs.local, clock, &local_project.key, Some(team_id)).await?;
    dbs.set_route(&local_project.key, Some(team_id.to_string()))
        .await;
    sweep_source(&dbs.local, project_id).await?;
    mark_search_pending(&team_db, &team_project_id).await?;
    let _ = team_db.push().await;
    Ok(())
}

async fn team_project_exists(db: &LocalDb, key: &str, expected_id: &str) -> Result<bool, DbError> {
    let key = key.to_string();
    let expected_id = expected_id.to_string();
    db.query_opt(
        "SELECT id FROM projects WHERE UPPER(key) = UPPER(?1) LIMIT 1",
        (key,),
        |row| row.text(0),
    )
    .await
    .map(|found| found.is_some_and(|id| id != expected_id))
}

/// The move-to-team quiesce gate's liveness query. The move re-roots every id in
/// the project graph with the team prefix (`copy_project_graph`) and then sweeps
/// the source, so any concurrent writer or in-memory handle still keyed to the
/// pre-move ids would corrupt or dangle. The gate therefore blocks the move on
/// GENUINELY live work — never on the durable non-terminal job-row population
/// (`pending` / `blocked` / `running`) that every real project accumulates and
/// keeps forever: parked resumable host waits and unstarted recipe nodes are a
/// designed steady state, not a signal of activity (see
/// `docs/turn-process-recovery.md`). Gating on those rows made the feature
/// unusable on any project that had ever done real work.
///
/// Three populations are genuinely live and block:
///
/// 1. **Jobs with a live in-memory agent process.** `live_job_ids` is threaded
///    in from the caller's `Orchestrator::process_state`, because in-memory
///    process liveness — not `job.status` — is the source of truth for "actually
///    running". EVERY registry entry counts, warm (live + idle) processes
///    included: a warm process still holds a backend session handle keyed to the
///    pre-move ids, so letting the move re-key and sweep beneath it would strand
///    that handle. Blocking on warm processes (rather than evicting them before
///    the copy) is the deliberate, fail-closed choice — it needs no
///    evict-then-copy race window, and a warm process idles out of existence on
///    its own via the warm-process GC, after which the move passes.
///
/// 2. **Executions with undelivered DAG advancement** — a non-terminal
///    (`pending` / `running`) `advance_dag` outbox row. That row is claimed or
///    queued advancement work between agent processes, and `effect_outbox` is
///    deliberately absent from `COPY_ORDER`, so proceeding would drop the
///    advance from the team copy and strand it against a swept-away source
///    execution. This closes the between-processes window where a DAG worker
///    advances an execution with no live process attached. A quiesced project
///    has none: the drain worker carries every advance to `done`, and startup
///    resets any `running` rows back to `pending` for replay.
///
/// 3. **Pending main incident sources** — replay still needs canonical check
///    observations that do not copy into the destination. Drain source work
///    before the move can sweep those observations away.
async fn blocking_work(
    db: &LocalDb,
    project_id: &str,
    live_job_ids: &HashSet<String>,
) -> Result<Vec<BlockingJob>, DbError> {
    let mut blocking = Vec::new();
    for job_id in live_job_ids {
        if let Some(job) = live_process_job(db, project_id, job_id).await? {
            blocking.push(job);
        }
    }
    blocking.extend(advancing_executions(db, project_id).await?);
    let source_count = db.query_one(
        "SELECT COUNT(*) FROM main_incident_sources WHERE project_id=?1 AND processed_at IS NULL",
        (project_id.to_string(),), |row| row.i64(0),
    ).await?;
    if source_count > 0 {
        blocking.push(BlockingJob {
            id: project_id.to_string(),
            status: INCIDENT_SOURCES_STATUS.to_string(),
            issue_number: None,
            node_name: Some(format!("{source_count} pending main incident source(s)")),
        });
    }
    Ok(blocking)
}

/// Resolve one live-process job id to a [`BlockingJob`], but only if it belongs
/// to the project being moved. The membership predicate mirrors the `jobs`
/// entry in [`COPY_ORDER`]: a job joins the move via its own `project_id`, its
/// issue, or its execution, so a live process on any of those blocks.
async fn live_process_job(
    db: &LocalDb,
    project_id: &str,
    job_id: &str,
) -> Result<Option<BlockingJob>, DbError> {
    db.query_opt(
        "SELECT j.id, j.status, i.number, j.node_name
         FROM jobs j
         LEFT JOIN issues i ON i.id = j.issue_id
         WHERE j.id = ?2
           AND (j.project_id = ?1
                OR j.issue_id IN (SELECT id FROM issues WHERE project_id = ?1)
                OR j.execution_id IN (
                    SELECT id FROM executions
                    WHERE project_id = ?1
                       OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1)))",
        (project_id.to_string(), job_id.to_string()),
        |row| {
            Ok(BlockingJob {
                id: row.text(0)?,
                status: row.text(1)?,
                issue_number: row.opt_i64(2)?,
                node_name: row.opt_text(3)?,
            })
        },
    )
    .await
}

/// Executions with undelivered DAG advancement queued in the effect outbox
/// (`advance_dag` is keyed by execution; PR dispatch carries it in its payload).
/// PR publication intents must drain before their journal can move. Reported as [`BlockingJob`]s
/// with the synthetic [`ADVANCING_STATUS`] so the surfaced list names them.
async fn advancing_executions(db: &LocalDb, project_id: &str) -> Result<Vec<BlockingJob>, DbError> {
    let project_id = project_id.to_string();
    db.query_all(
        "SELECT DISTINCT e.id, i.number
         FROM effect_outbox eo
         JOIN executions e ON e.id = CASE eo.kind
             WHEN 'advance_dag' THEN eo.dedupe_key
             WHEN 'pr_publish' THEN json_extract(eo.payload_json, '$.execution_id') END
         LEFT JOIN issues i ON i.id = e.issue_id
         WHERE eo.kind IN ('advance_dag', 'pr_publish')
           AND eo.state IN ('pending', 'running')
           AND (e.project_id = ?1
                OR e.issue_id IN (SELECT id FROM issues WHERE project_id = ?1))",
        (project_id,),
        |row| {
            Ok(BlockingJob {
                id: row.text(0)?,
                status: ADVANCING_STATUS.to_string(),
                issue_number: row.opt_i64(1)?,
                node_name: None,
            })
        },
    )
    .await
}

/// Refuse to move a project any of whose executions has been archived out of
/// the hot tables ([`crate::storage::history_pack::evict`]).
///
/// The move copies hot rows, and an archived execution's `events`,
/// `event_vibes`, `event_read_tokens` and `tool_invocations` rows are only in
/// its history pack. A team replica has no history catalog and reads history
/// only from its own rows, so the team copy would hold that execution with no
/// transcript, and the source sweep would then drop the catalog's claim to it.
/// Until the move can re-hydrate packed rows into the replica, it says so
/// instead of silently moving a project with its history missing.
async fn refuse_archived_history(db: &LocalDb, project_id: &str) -> MoveProjectResult<()> {
    if crate::storage::events::history::archived_run_sql(db, "r.id") == "0" {
        return Ok(());
    }
    let archived = db
        .query_one(
            "SELECT COUNT(*) FROM history_tier
             WHERE kind = 'execution' AND evicted_at IS NOT NULL
               AND scope_id IN (SELECT id FROM executions
                                WHERE project_id = ?1
                                   OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))",
            (project_id.to_string(),),
            |row| row.i64(0),
        )
        .await?;
    if archived == 0 {
        return Ok(());
    }
    Err(MoveProjectError::Gate(
        MoveProjectGateFailure::ArchiveUnavailable {
            detail: format!(
                "{archived} of its executions are archived in history packs on this machine, \
                 and a team replica reads history only from its own rows, so the team copy \
                 would have no transcript for them"
            ),
        },
    ))
}

/// Copy the archived bytes the moving project's rows point at into the team
/// replica's content store.
///
/// An archived row's pointer (`execution_history.pack_hash`, a blobbed event's
/// segment hashes) means "in this database's store", and the move changes
/// which store that is: the private file archive on this side, the team store
/// on the other. So every object the moved rows name is put to the team store
/// first. A segment not yet offloaded comes from its compressed
/// `archival_blobs` row; a pack still inline travels with its row. An object
/// the private archive no longer has reads as a stub on both sides and does
/// not block the move; an archive that cannot answer (offline, or absent)
/// does, rather than letting the team copy point at bytes no member has.
async fn copy_archived_objects(
    source: &LocalDb,
    target: &LocalDb,
    project_id: &str,
) -> MoveProjectResult<usize> {
    let packs: BTreeSet<String> = source
        .query_all(
            "SELECT pack_hash FROM execution_history
             WHERE pack_hash IS NOT NULL AND execution_id IN (
                 SELECT id FROM executions
                 WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await?
        .into_iter()
        .collect();
    let segments: BTreeSet<String> = source
        .query_all(
            format!(
                "SELECT data FROM events WHERE ({PROJECT_EVENTS_WHERE})
                   AND storage_mode = 'gitcoord' AND content_commit IS NULL"
            ),
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await?
        .iter()
        .flat_map(|data| crate::storage::events::segment_hashes(data))
        .collect();
    if packs.is_empty() && segments.is_empty() {
        return Ok(0);
    }

    let unavailable = |detail: String| {
        MoveProjectError::Gate(MoveProjectGateFailure::ArchiveUnavailable { detail })
    };
    let Some(team_store) = target.content_store().cloned() else {
        return Err(unavailable("the team replica has no content store".into()));
    };
    let Some(private_store) = source.content_store().cloned() else {
        return Err(unavailable("this database has no archive".into()));
    };
    let mut copied = 0;
    let objects = packs
        .iter()
        .map(|hash| (hash, "pack"))
        .chain(segments.iter().map(|hash| (hash, "segment")));
    for (hash, kind) in objects {
        let stored = private_store
            .get(hash)
            .await
            .map_err(|error| unavailable(format!("archived {kind} {hash}: {error}")))?;
        let bytes = match stored {
            Some(bytes) => Some(bytes),
            None if kind == "segment" => legacy_segment(source, hash).await?,
            None => None,
        };
        let Some(bytes) = bytes else {
            log::warn!(
                "move: archived {kind} {hash} is already missing from this database's archive; \
                 the team copy reads it as a stub, as this database does"
            );
            continue;
        };
        team_store.put(hash, &bytes).await.map_err(|error| {
            unavailable(format!("putting {kind} {hash} to the team store: {error}"))
        })?;
        copied += 1;
    }
    Ok(copied)
}

/// A segment the archive offload has not moved yet: its `archival_blobs` row,
/// decompressed, when it hashes to its key.
async fn legacy_segment(db: &LocalDb, hash: &str) -> MoveProjectResult<Option<Vec<u8>>> {
    let stored = db
        .query_opt(
            "SELECT content FROM archival_blobs WHERE hash = ?1",
            (hash.to_string(),),
            |row| row.opt_blob(0),
        )
        .await?
        .flatten();
    Ok(stored
        .and_then(|blob| crate::storage::decompress(crate::storage::CODEC_ZSTD_V1, &blob).ok())
        .filter(|bytes| crate::storage::content_store::content_hash(bytes) == hash))
}

async fn copy_project_graph(
    source: &LocalDb,
    target: &LocalDb,
    project_id: &str,
    team_id: &str,
) -> MoveProjectResult<()> {
    let target_columns = table_columns(target).await?;
    let manifests = manifest_map();
    let mut deferred_updates = Vec::new();
    for spec in COPY_ORDER {
        let Some(copy_where_sql) = spec.copy_where_sql else {
            continue;
        };
        let Some(mut columns) = target_columns.get(spec.table).cloned() else {
            continue;
        };
        if spec.table == "messages" {
            // A message's address number counts within its database, so the
            // private one would collide with the team's own messages; left out
            // of the copy, the team's insert trigger mints the next team number.
            columns.retain(|column| column != "number");
        }
        let mut rows = load_rows(source, spec.table, copy_where_sql, project_id, &columns).await?;
        if rows.is_empty() {
            continue;
        }
        if spec.table == "executions" {
            // A team replica has no prompt table, so its snapshots carry their
            // skills' prompts inline.
            if let Some(at) = columns.iter().position(|column| column == "snapshot") {
                for values in &mut rows {
                    if let Value::Text(json) = &values[at] {
                        let inline =
                            crate::storage::skill_prompts::inline_snapshot_text(source, json)
                                .await?;
                        values[at] = Value::Text(inline);
                    }
                }
            }
        }
        let id_columns = manifests.get(spec.table).ok_or_else(|| {
            MoveProjectError::Internal(format!("missing re-key manifest for {}", spec.table))
        })?;
        deferred_updates
            .extend(insert_rows(target, spec.table, &columns, rows, id_columns, team_id).await?);
    }
    apply_deferred_reference_updates(target, deferred_updates).await?;
    Ok(())
}

fn manifest_map() -> HashMap<&'static str, HashSet<&'static str>> {
    PROJECT_REKEY_MANIFEST
        .iter()
        .map(|entry| (entry.table, entry.id_columns.iter().copied().collect()))
        .collect()
}

async fn table_columns(db: &LocalDb) -> Result<HashMap<String, Vec<String>>, DbError> {
    db.read(|conn| {
        Box::pin(async move {
            let mut tables = conn
                .query("SELECT name FROM sqlite_master WHERE type='table'", ())
                .await?;
            let mut out = HashMap::new();
            while let Some(row) = tables.next().await? {
                let table = row.text(0)?;
                let pragma = format!("PRAGMA table_info({table})");
                let mut cols = conn.query(&pragma, ()).await?;
                let mut names = Vec::new();
                while let Some(col) = cols.next().await? {
                    names.push(col.text(1)?);
                }
                out.insert(table, names);
            }
            Ok(out)
        })
    })
    .await
}

async fn load_rows(
    db: &LocalDb,
    table: &str,
    where_sql: &str,
    project_id: &str,
    columns: &[String],
) -> Result<Vec<Vec<Value>>, DbError> {
    let select_columns = columns
        .iter()
        .map(|column| {
            if table == "projects" && column == "team_id" {
                "workspace_id AS team_id".to_string()
            } else {
                column.clone()
            }
        })
        .collect::<Vec<_>>();
    let sql = format!(
        "SELECT {} FROM {table} WHERE {where_sql}",
        select_columns.join(", ")
    );
    let project_id = project_id.to_string();
    let column_count = columns.len();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(&sql, (project_id.as_str(),)).await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                let mut values = Vec::with_capacity(column_count);
                for idx in 0..column_count {
                    values.push(row.get_value(idx)?);
                }
                out.push(values);
            }
            Ok(out)
        })
    })
    .await
}

async fn insert_rows(
    db: &LocalDb,
    table: &'static str,
    columns: &[String],
    rows: Vec<Vec<Value>>,
    id_columns: &HashSet<&'static str>,
    team_id: &str,
) -> MoveProjectResult<Vec<DeferredReferenceUpdate>> {
    let placeholders = (1..=columns.len())
        .map(|idx| format!("?{idx}"))
        .collect::<Vec<_>>()
        .join(", ");
    let counted_key = counted_copy_key(table);
    let primary_key = primary_key_columns(db, table).await?;
    if let Some(key) = counted_key {
        if primary_key != [key] {
            return Err(MoveProjectError::Internal(format!(
                "{table} primary key is {primary_key:?}, not the counted key {key}"
            )));
        }
    }
    let sql = copy_insert_sql(table, columns, &primary_key, &placeholders);
    let columns = columns.to_vec();
    let team_id = team_id.to_string();
    let id_columns = id_columns.clone();
    let deferred_columns = deferred_reference_columns(table);
    db.write(|conn| {
        let sql = sql.clone();
        let columns = columns.clone();
        let rows = rows.clone();
        let team_id = team_id.clone();
        let id_columns = id_columns.clone();
        let deferred_columns = deferred_columns.to_vec();
        Box::pin(async move {
            let id_idx = if deferred_columns.is_empty() {
                None
            } else {
                Some(
                    columns
                        .iter()
                        .position(|column| column == "id")
                        .ok_or_else(|| DbError::Internal(format!("{table} has no id column")))?,
                )
            };
            let mut deferred_updates = Vec::new();
            for mut values in rows {
                for (idx, column) in columns.iter().enumerate() {
                    if id_columns.contains(column.as_str()) {
                        if let Value::Text(value) = &values[idx] {
                            values[idx] =
                                Value::Text(rekey_to_team(value, &team_id).map_err(|e| {
                                    DbError::Internal(format!("re-keying {table}.{column}: {e}"))
                                })?);
                        }
                    }
                    if table == "projects" && column == "team_id" {
                        values[idx] = Value::Text(team_id.clone());
                    }
                    if table == "executions" && column == "snapshot" {
                        // The move only re-keys structural id columns plus this typed
                        // execution snapshot. Other JSON/text payloads are display or
                        // audit content for this slice and intentionally stay untouched.
                        if let Value::Text(json) = &values[idx] {
                            let mut snapshot = crate::config::snapshot_migrate::load(json)
                                .map_err(|e| {
                                    DbError::Internal(format!(
                                        "deserializing execution snapshot: {e}"
                                    ))
                                })?;
                            snapshot.rekey_to_team(&team_id).map_err(|e| {
                                DbError::Internal(format!("re-keying execution snapshot: {e}"))
                            })?;
                            values[idx] =
                                Value::Text(snapshot.to_json().map_err(DbError::Internal)?);
                        }
                    }
                    if deferred_columns.contains(&column.as_str()) {
                        if let Value::Text(value) = &values[idx] {
                            if !value.is_empty() {
                                let id_idx = id_idx.ok_or_else(|| {
                                    DbError::Internal(format!(
                                        "{table} deferred reference missing id column"
                                    ))
                                })?;
                                let id = match &values[id_idx] {
                                    Value::Text(id) => id.clone(),
                                    _ => {
                                        return Err(DbError::Internal(format!(
                                            "{table}.id is not text"
                                        )))
                                    }
                                };
                                deferred_updates.push(DeferredReferenceUpdate {
                                    table,
                                    column: column.clone(),
                                    id,
                                    value: value.clone(),
                                });
                                values[idx] = Value::Null;
                            }
                        }
                    }
                }
                let counted = match counted_key {
                    Some(key) => {
                        let key_value = columns
                            .iter()
                            .position(|column| column == key)
                            .and_then(|idx| match &values[idx] {
                                Value::Text(value) => Some(value.clone()),
                                _ => None,
                            })
                            .ok_or_else(|| {
                                DbError::Internal(format!("{table}.{key} is not copied text"))
                            })?;
                        if table == "event_vibes" {
                            // The source's table-wide revision is another
                            // database's clock; take the next one here.
                            if let Some(idx) = columns.iter().position(|c| c == "revision") {
                                values[idx] = Value::Integer(next_vibe_revision(conn).await?);
                            }
                        }
                        let prior = copied_prior(conn, table, &key_value).await?;
                        Some((key_value, prior))
                    }
                    None => None,
                };
                conn.execute(&sql, values.clone())
                    .await
                    .map_err(|error| DbError::Internal(format!("copying {table}: {error}")))?;
                if let Some((key_value, prior)) = counted {
                    record_copied_row(conn, &key_value, prior).await?;
                }
            }
            Ok(deferred_updates)
        })
    })
    .await
    .map_err(MoveProjectError::Db)
}

/// The copy statement for one table.
///
/// A retried move finds rows an earlier attempt already copied, so the copy
/// upserts on the primary key and keeps each row's identity. It never uses
/// `INSERT OR REPLACE`: that deletes the conflicting row, and deleting a
/// parent (a project, issue, job or run) cascades through its already copied
/// events without the removal reaching the skyline counters, which the
/// recopy then counts a second time. A conflict on any other unique index
/// fails the copy instead of deleting an unrelated row. A table without a
/// declared primary key takes a plain insert.
fn copy_insert_sql(
    table: &str,
    columns: &[String],
    primary_key: &[String],
    placeholders: &str,
) -> String {
    let insert = format!(
        "INSERT INTO {table} ({}) VALUES ({placeholders})",
        columns.join(", ")
    );
    if primary_key.is_empty() {
        return insert;
    }
    let updates = columns
        .iter()
        .filter(|column| !primary_key.contains(column))
        .map(|column| format!("{column} = excluded.{column}"))
        .collect::<Vec<_>>();
    let conflict = primary_key.join(", ");
    if updates.is_empty() {
        format!("{insert} ON CONFLICT({conflict}) DO NOTHING")
    } else {
        format!(
            "{insert} ON CONFLICT({conflict}) DO UPDATE SET {}",
            updates.join(", ")
        )
    }
}

/// The declared primary key of `table` in `db`, in key order.
async fn primary_key_columns(db: &LocalDb, table: &str) -> Result<Vec<String>, DbError> {
    let mut keyed = db
        .query_all(format!("PRAGMA table_info({table})"), (), |row| {
            Ok((row.i64(5)?, row.text(1)?))
        })
        .await?
        .into_iter()
        .filter(|(position, _)| *position > 0)
        .collect::<Vec<_>>();
    keyed.sort_unstable();
    Ok(keyed.into_iter().map(|(_, column)| column).collect())
}

/// Copied tables whose destination rows feed the skyline watermarks, with the
/// primary key each actual write is recorded under.
fn counted_copy_key(table: &str) -> Option<&'static str> {
    match table {
        "events" => Some("id"),
        "event_vibes" => Some("event_id"),
        _ => None,
    }
}

/// The destination row a counted copy is about to write over, if any.
enum CopiedPrior {
    Event(Option<EventMutationSnapshot>),
    /// `None` when no vibe row exists; the inner value is its owning session.
    Vibe(Option<Option<String>>),
}

async fn copied_prior(
    conn: &cairn_db::storage::TrackedConnection,
    table: &str,
    key: &str,
) -> Result<CopiedPrior, DbError> {
    Ok(match table {
        "events" => CopiedPrior::Event(snapshot_event(conn, key).await?),
        _ => CopiedPrior::Vibe(vibe_owner(conn, key).await?),
    })
}

async fn vibe_owner(
    conn: &cairn_db::storage::TrackedConnection,
    event_id: &str,
) -> Result<Option<Option<String>>, DbError> {
    let mut rows = conn
        .query(
            "SELECT session_id FROM event_vibes WHERE event_id = ?1",
            [event_id],
        )
        .await?;
    let owner = match rows.next().await? {
        Some(row) => Some(row.opt_text(0)?),
        None => None,
    };
    Ok(owner)
}

async fn next_vibe_revision(conn: &cairn_db::storage::TrackedConnection) -> Result<i64, DbError> {
    let mut rows = conn
        .query(
            "SELECT COALESCE((SELECT revision FROM event_vibes ORDER BY revision DESC LIMIT 1), 0) + 1",
            (),
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.i64(0),
        None => Ok(1),
    }
}

/// Record a counted copy after its row was actually written, against the
/// session ownership the destination row now holds.
async fn record_copied_row(
    conn: &cairn_db::storage::TrackedConnection,
    key: &str,
    prior: CopiedPrior,
) -> Result<(), DbError> {
    match prior {
        CopiedPrior::Event(None) => record_event_insert(conn, key).await,
        CopiedPrior::Event(Some(previous)) => {
            record_event_rewrite(conn, key, previous.session_id.as_deref()).await
        }
        CopiedPrior::Vibe(prior) => {
            let owner = vibe_owner(conn, key).await?.flatten();
            match (prior, owner) {
                (Some(Some(old)), Some(new)) if old == new => {
                    record_vibe_change(conn, &new, key, 0).await
                }
                (prior, owner) => {
                    if let Some(Some(old)) = prior {
                        record_vibe_change(conn, &old, key, -1).await?;
                    }
                    if let Some(new) = owner {
                        record_vibe_change(conn, &new, key, 1).await?;
                    }
                    Ok(())
                }
            }
        }
    }
}

fn deferred_reference_columns(table: &'static str) -> &'static [&'static str] {
    match table {
        // These columns can point to rows copied later in the same table or in a
        // later table. Turso enforces foreign keys immediately, so copy with the
        // reference temporarily cleared and restore it once the whole graph exists.
        "artifacts" => &["parent_version_id"],
        "issues" => &["parent_issue_id", "parent_job_id"],
        "jobs" => &[
            "parent_job_id",
            "current_turn_id",
            "resume_session_id",
            "turn_end_check_attempt_id",
        ],
        "sessions" => &["replaced_by_id", "parent_session_id"],
        "turns" => &["predecessor_id"],
        _ => &[],
    }
}

async fn apply_deferred_reference_updates(
    db: &LocalDb,
    updates: Vec<DeferredReferenceUpdate>,
) -> Result<(), DbError> {
    if updates.is_empty() {
        return Ok(());
    }
    db.write(|conn| {
        let updates = updates.clone();
        Box::pin(async move {
            for update in updates {
                let sql = format!(
                    "UPDATE {} SET {} = ?1 WHERE id = ?2",
                    update.table, update.column
                );
                let updated = conn
                    .execute(&sql, (update.value.as_str(), update.id.as_str()))
                    .await
                    .map_err(|error| {
                        DbError::Internal(format!(
                            "backfilling {}.{} for {}: {error}",
                            update.table, update.column, update.id
                        ))
                    })?;
                if updated != 1 {
                    return Err(DbError::Internal(format!(
                        "backfilling {}.{} for {} updated {updated} rows",
                        update.table, update.column, update.id
                    )));
                }
            }
            Ok(())
        })
    })
    .await
}

async fn verify_team_prefixes(
    db: &LocalDb,
    team_id: &str,
    project_id: &str,
) -> MoveProjectResult<()> {
    let manifests = manifest_map();
    for spec in COPY_ORDER {
        let Some(copy_where_sql) = spec.copy_where_sql else {
            continue;
        };
        let Some(columns) = manifests.get(spec.table) else {
            continue;
        };
        for column in columns {
            let sql = format!(
                "SELECT {column} FROM {} WHERE {} AND {column} IS NOT NULL",
                spec.table, copy_where_sql
            );
            let values = db
                .query_all(sql, (project_id.to_string(),), |row| row.opt_text(0))
                .await?;
            for value in values.into_iter().flatten() {
                if value.starts_with(&format!("{team_id}~")) {
                    continue;
                }
                if value.contains('~') || is_canonical_uuid(&value) {
                    return Err(MoveProjectError::Internal(format!(
                        "{}.{column} contains mis-routed id {value}",
                        spec.table
                    )));
                }
            }
        }
    }
    Ok(())
}

fn is_canonical_uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|uuid| uuid.to_string() == value)
}

async fn mark_search_pending(db: &LocalDb, project_id: &str) -> Result<(), DbError> {
    let project_id = project_id.to_string();
    db.execute(
        "UPDATE search_outbox SET status = 'pending'
         WHERE source_id = ?1
            OR source_id IN (SELECT id FROM issues WHERE project_id = ?1)
            OR source_id IN (SELECT id FROM jobs WHERE project_id = ?1)
            OR source_id IN (SELECT id FROM runs WHERE project_id = ?1)",
        (project_id,),
    )
    .await?;
    Ok(())
}

/// Sweep a project whose private and shared rows are both in `db`: every local
/// project, and the move path's source database.
pub(crate) async fn sweep_project(db: &LocalDb, project_id: &str) -> Result<(), DbError> {
    sweep_project_with_route(db, project_id, None).await
}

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
            // One database, so one transaction carries both halves and the
            // id sets are readable as subqueries.
            sweep_private_half(
                conn,
                project_id.as_str(),
                &OwnerIds::SameDatabase,
                project_key.as_deref(),
                project_key.as_deref(),
            )
            .await?;
            sweep_shared_half(conn, project_id.as_str()).await
        })
    })
    .await
}

/// Sweep only the shared half against a database that holds nothing else.
///
/// The team replica's lineage is exactly the shared tables, so this is the
/// complete and correct sweep for a team-scoped project id handed a bare team
/// handle — the project-create rollback path, where the project is new and owns
/// no private rows yet. A team project's accumulated private rows are swept by
/// [`sweep_team_project`], which has both databases to work with.
pub(crate) async fn sweep_project_shared_only(
    db: &LocalDb,
    project_id: &str,
) -> Result<(), DbError> {
    let project_id = project_id.to_string();
    db.write(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move { sweep_shared_half(conn, project_id.as_str()).await })
    })
    .await
}

/// Delete a TEAM project's rows across the two databases that hold them.
///
/// There is no cross-database transaction, so the halves commit independently
/// and the ORDER is chosen for what a partial failure leaves behind. The private
/// half runs first: if it fails the team replica is untouched, and if the shared
/// half then fails the project row, its route, and the owner id sets are all
/// still there, so re-running delete finds the project, re-materializes the same
/// ids, no-ops through the already-empty private half, and retries the shared
/// one. The reverse order cannot recover — once the replica has dropped the
/// project row, `delete_routed` returns `NotFound` and the private rows it never
/// reached are unreachable forever.
pub(crate) async fn sweep_team_project(
    private_db: &LocalDb,
    team_db: &LocalDb,
    project_id: &str,
    project_key: &str,
) -> Result<(), DbError> {
    let owner_ids = materialize_owner_ids(team_db, project_id).await?;
    let id = project_id.to_string();
    let project_key = cairn_uri::canonical_project(project_key);
    private_db
        .write(|conn| {
            let id = id.clone();
            let owner_ids = owner_ids.clone();
            let project_key = project_key.clone();
            Box::pin(async move {
                sweep_private_half(
                    conn,
                    id.as_str(),
                    &owner_ids,
                    Some(project_key.as_str()),
                    None,
                )
                .await
            })
        })
        .await?;
    let id = project_id.to_string();
    team_db
        .write(|conn| {
            let id = id.clone();
            Box::pin(async move { sweep_shared_half(conn, id.as_str()).await })
        })
        .await
}

/// Read every owner id set from the database that holds the shared lineage.
async fn materialize_owner_ids(db: &LocalDb, project_id: &str) -> Result<OwnerIds, DbError> {
    let mut sets = HashMap::new();
    for set in OwnerSet::ALL {
        let project_id = project_id.to_string();
        let ids = db
            .query_all(set.select_ids_sql(), (project_id,), |row| row.text(0))
            .await
            .map_err(|error| {
                DbError::Internal(format!("materializing owned {} ids: {error}", set.table()))
            })?;
        sets.insert(set, ids);
    }
    Ok(OwnerIds::Materialized(sets))
}

/// Where the sweep reads owner id sets from.
#[derive(Debug, Clone)]
pub(super) enum OwnerIds {
    /// Both lineages are one database: address owned rows by subquery.
    SameDatabase,
    /// The shared lineage is a different database: its ids were read up front
    /// and are bound into each delete.
    Materialized(HashMap<OwnerSet, Vec<String>>),
}

/// How many ids one statement binds. Deleting a large project's private rows
/// costs a few more round trips rather than one statement that could exceed the
/// engine's bound-parameter limit.
const OWNER_ID_CHUNK: usize = 500;

async fn sweep_source(db: &LocalDb, project_id: &str) -> Result<(), DbError> {
    sweep_project(db, project_id).await
}

/// Delete every private-lineage row the project owns. Always runs against the
/// per-install database, whichever database owns the project row.
async fn sweep_private_half(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    owner_ids: &OwnerIds,
    channel_project_key: Option<&str>,
    route_project_key: Option<&str>,
) -> Result<(), DbError> {
    for spec in COPY_ORDER.iter().rev() {
        if spec.lineage()? != TableLineage::Private {
            continue;
        }
        for (sql, params) in spec.private_statements(project_id, owner_ids)? {
            conn.execute(&sql, params)
                .await
                .map_err(|error| DbError::Internal(format!("sweeping {}: {error}", spec.table)))?;
        }
    }
    // Key-addressed channel state is private too, but cannot be discovered from
    // the project-id graph. Sweep it in this same recoverable transaction before
    // either the project row or its route can disappear. The move path passes no
    // key, so moving a project deliberately preserves these rows.
    if let Some(project_key) = channel_project_key {
        sweep_channel_surfaces(conn, project_key).await?;
    }
    // The routing root is private too, and deleting it is what releases the key
    // for reuse. Only the local-delete path asks for it: a team project's route
    // is removed through `DbState::remove_project_route`, which also evicts the
    // in-memory routing entry.
    if let Some(project_key) = route_project_key {
        conn.execute(
            "DELETE FROM project_routes WHERE project_key = ?1",
            (project_key,),
        )
        .await
        .map_err(|error| DbError::Internal(format!("sweeping project_routes: {error}")))?;
    }
    Ok(())
}

/// Delete every shared-lineage row the project owns, ending with the project
/// row itself. Runs against whichever database owns the project.
async fn sweep_shared_half(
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
        if spec.lineage()? != TableLineage::Shared {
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
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    use async_trait::async_trait;

    use tempfile::tempdir;

    use super::*;
    use crate::channels::discord::{DiscordApi, DiscordGuildPermissions, DiscordRemoteChannel};
    use crate::channels::discord_surfaces::DiscordSurfaceReconciler;
    use crate::storage::{
        MigrationRunner, SearchIndex, TableScope, TABLE_SCOPES, TURSO_MIGRATIONS,
    };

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
            INSERT INTO memories(id, project_id, content, job_id, node_seq, created_at, updated_at)
              VALUES ('memory-delete', 'project-delete', 'memory', 'job-delete', 1, 1, 1);
            INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, opened_at, updated_at)
              VALUES ('merge-delete', 'job-delete', 'project-delete', 'issue-delete', 'MR', 'source', 'main', 1, 1);
            INSERT INTO merge_attempt_events(event_id, attempt_id, sequence, project_id, merge_request_id, job_id, state, target_ref, source_ref, policy_json, created_at)
              VALUES ('merge-event-delete', 'attempt', 1, 'project-delete', 'merge-delete', 'job-delete', 'succeeded', 'main', 'source', '{}', 1);
            INSERT INTO human_base_merge_policy_events(event_id, project_id, prior_policy_json, policy_json, actor_principal_json, appearance_snapshot_json, created_at)
              VALUES ('merge-policy-event-delete', 'project-delete', '{}', '{}', '{}', '{}', 1);
            INSERT INTO pack_catalog(content_hash, project_id, repository_id, object_format, byte_count, pack_checksum, object_count, kind, tip_commit, created_at, publication_state)
              VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'project-delete', 'repo', 'sha1', 1, 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb', 1, 'reachable', 'tip', 1, 'published');
            INSERT INTO pack_catalog_references(content_hash, project_id, repository_id, object_format, owner_kind, owner_id, created_at)
              VALUES ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 'project-delete', 'repo', 'sha1', 'mutation_delta', 'owner', 1);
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
    fn copy_upserts_on_the_primary_key_and_never_replaces() {
        let columns = ["a", "b", "c"].map(String::from);
        assert_eq!(
            copy_insert_sql("t", &columns, &["a".into(), "b".into()], "?1, ?2, ?3"),
            "INSERT INTO t (a, b, c) VALUES (?1, ?2, ?3) ON CONFLICT(a, b) DO UPDATE SET c = excluded.c"
        );
        assert_eq!(
            copy_insert_sql("t", &columns[..1], &["a".into()], "?1"),
            "INSERT INTO t (a) VALUES (?1) ON CONFLICT(a) DO NOTHING"
        );
        assert_eq!(
            copy_insert_sql("t", &columns[..1], &[], "?1"),
            "INSERT INTO t (a) VALUES (?1)"
        );
    }

    /// A project moved to a team takes the resolution cleanups it is owed (an
    /// issue's settlement, a cancelled turn's unanswered calls) with it,
    /// re-keyed like the issue and turn they name, and leaves none behind.
    #[tokio::test]
    async fn owed_resolution_cleanups_move_and_sweep_with_their_project() {
        let issue = "11111111-1111-4111-8111-111111111111";
        let turn = "22222222-2222-4222-8222-222222222222";
        let run = "33333333-3333-4333-8333-333333333333";
        let local = migrated_db("move-cleanups-local.db", TURSO_MIGRATIONS.to_vec()).await;
        let team = migrated_db(
            "move-cleanups-team.db",
            crate::storage::TEAM_MIGRATIONS.to_vec(),
        )
        .await;
        team.execute(
            "INSERT INTO teams(id, name, created_at, updated_at) VALUES ('team1', 'T', 1, 1)",
            (),
        )
        .await
        .unwrap();
        local
            .execute_batch(&format!(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                   VALUES('p','w','P','MOVE','',1,1);
                 INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
                   VALUES('{issue}','p',1,'I','merged',1,1);
                 INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
                   VALUES('j','p','{issue}','complete',1,1);
                 INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
                   VALUES('s','j','claude','closed',1,1);
                 INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
                   VALUES('{run}','p','j','s','exited',1,1);
                 INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
                   VALUES('{turn}','s','j','{run}',1,'running','initial',1,1);
                 UPDATE turns SET state='cancelled', end_reason='issue_merged' WHERE id='{turn}';"
            ))
            .await
            .unwrap();
        let issue_id = issue.to_string();
        local
            .write(|conn| {
                let issue_id = issue_id.clone();
                Box::pin(async move {
                    crate::execution::resolution_cleanups::record_issue(
                        conn,
                        &issue_id,
                        crate::transitions::Resolution::Merged,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        async fn owed(
            db: &LocalDb,
        ) -> crate::storage::DbResult<Vec<(String, String, Option<String>)>> {
            db.query_all(
                "SELECT kind, subject_id, run_id FROM resolution_cleanups ORDER BY kind",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
            .await
        }
        assert_eq!(owed(&local).await.unwrap().len(), 2);

        copy_project_graph(&local, &team, "p", "team1")
            .await
            .unwrap();
        let moved = |id: &str| rekey_to_team(id, "team1").unwrap();
        assert_eq!(
            owed(&team).await.unwrap(),
            vec![
                ("calls".to_string(), moved(turn), Some(moved(run))),
                ("issue".to_string(), moved(issue), None),
            ]
        );
        sweep_project(&local, "p").await.unwrap();
        assert!(owed(&local).await.unwrap().is_empty());
    }

    #[test]
    fn skyline_cache_is_swept_but_never_copied() {
        let cache = COPY_ORDER
            .iter()
            .find(|entry| entry.table == "session_skyline_cache")
            .unwrap();
        assert!(cache.copy_where_sql.is_none());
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
        let binding_ref = db
            .query_text(
                "SELECT binding_ref FROM channel_outbound WHERE id = 'outbound-delete'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(binding_ref.strip_suffix(":0"), Some("prompt-delete"));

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

        // Copying onto rows that already exist (a retried move) rewrites them
        // in place. Recopying the parent run must not cascade its events away
        // uncounted, and the vibe takes this database's next revision rather
        // than the source's.
        let columns = table_columns(&db).await.unwrap();
        for (table, where_sql, bound) in [
            ("runs", "?1 IS NOT NULL", "any"),
            ("events", "session_id = ?1", SESSION),
            ("event_vibes", "session_id = ?1", SESSION),
        ] {
            let rows = load_rows(&db, table, where_sql, bound, &columns[table])
                .await
                .unwrap();
            insert_rows(&db, table, &columns[table], rows, &HashSet::new(), "team")
                .await
                .unwrap();
        }
        assert_eq!(count_rows(&db, "events").await, 2);
        assert_eq!(watermark(db.clone()).await, [(2, 1)]);
        assert_eq!(
            db.query_opt_i64(
                "SELECT revision FROM event_vibes WHERE event_id = 'event-issue-run'",
                ()
            )
            .await
            .unwrap(),
            Some(8)
        );

        let search = Arc::new(SearchIndex::open_or_create(tempdir().unwrap().keep()).unwrap());
        let dbs = DbState::new(db.clone(), search);
        crate::projects::crud::delete_routed(&dbs, "project-delete")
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

        let search = Arc::new(SearchIndex::open_or_create(tempdir().unwrap().keep()).unwrap());
        let dbs = DbState::new(db.clone(), search);
        crate::projects::crud::delete_routed(&dbs, "project-delete")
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

    // === Quiesce-gate (`blocking_work`) tests ===

    #[test]
    fn notquiesced_display_names_the_blocking_work() {
        // The gate failure renders a self-contained, user-facing sentence that
        // keeps the `NotQuiesced` token (matched by the frontend) and lists the
        // blocking work.
        let failure = MoveProjectGateFailure::NotQuiesced {
            blocking_jobs: vec![
                BlockingJob {
                    id: "job-live".to_string(),
                    status: "running".to_string(),
                    issue_number: Some(12),
                    node_name: Some("builder".to_string()),
                },
                BlockingJob {
                    id: "exec-abc12345def".to_string(),
                    status: ADVANCING_STATUS.to_string(),
                    issue_number: None,
                    node_name: None,
                },
            ],
        };
        let rendered = failure.to_string();
        assert!(rendered.starts_with("NotQuiesced:"), "got {rendered}");
        assert!(rendered.contains("issue #12 · builder"), "got {rendered}");
        assert!(
            rendered.contains("job exec-abc (advancing)"),
            "got {rendered}"
        );
    }

    #[tokio::test]
    async fn gate_blocks_on_pending_advance_then_passes_when_drained() {
        // An undelivered advance_dag outbox row for one of the project's
        // executions blocks the move: effect_outbox is not copied, so the
        // advance would be lost against a swept-away source. Once the row
        // reaches a terminal state, the move passes. Pins the mid-advance-window
        // decision.
        let db = gate_db().await;
        insert_issue(&db, "iss", 3, "active").await;
        insert_execution(&db, "exec", "iss").await;
        insert_advance_outbox(&db, "eob-1", "exec", "running").await;

        let blocking = blocking_work(&db, "proj", &HashSet::new()).await.unwrap();
        assert_eq!(blocking.len(), 1);
        assert_eq!(blocking[0].id, "exec");
        assert_eq!(blocking[0].status, ADVANCING_STATUS);
        assert_eq!(blocking[0].issue_number, Some(3));

        db.execute(
            "UPDATE effect_outbox SET state = 'done' WHERE id = 'eob-1'",
            (),
        )
        .await
        .unwrap();
        let after = blocking_work(&db, "proj", &HashSet::new()).await.unwrap();
        assert!(
            after.is_empty(),
            "a drained advance must not block, got {after:?}"
        );
    }

    /// A team replica reads history only from its own rows, so a project with
    /// an archived execution cannot move without losing that transcript: the
    /// gate refuses it by name. Packed but not archived, it still moves.
    #[tokio::test]
    async fn gate_refuses_a_project_with_archived_history() {
        use crate::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        };

        let db = migrated_db("gate-archived-history.db", TURSO_MIGRATIONS.to_vec()).await;
        seed_fixture_execution(&db, "gate-archived-history").await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        refuse_archived_history(&db, "p")
            .await
            .expect("a packed, unarchived project moves");

        archive_for_test(&db).await;
        let refused = refuse_archived_history(&db, "p")
            .await
            .expect_err("an archived execution blocks the move");
        let MoveProjectError::Gate(failure) = refused else {
            panic!("not a gate failure: {refused:?}");
        };
        assert!(
            matches!(failure, MoveProjectGateFailure::ArchiveUnavailable { .. }),
            "{failure:?}"
        );
        let message = failure.to_string();
        assert!(message.starts_with("ArchiveUnavailable:"), "{message}");
        assert!(message.contains("1 of its executions"), "{message}");
        refuse_archived_history(&db, "another-project")
            .await
            .expect("another project's archive does not block this one");
    }

    #[tokio::test]
    async fn gate_blocks_on_pr_publish_until_settled() {
        let db = gate_db().await;
        insert_issue(&db, "iss", 3, "active").await;
        insert_execution(&db, "exec", "iss").await;
        db.execute("INSERT INTO effect_outbox(id,kind,dedupe_key,payload_json,state,created_at,updated_at) VALUES('pr-intent','pr_publish','attempt','{\"execution_id\":\"exec\"}','pending',1,1)",()).await.unwrap();
        let blocking = blocking_work(&db, "proj", &HashSet::new()).await.unwrap();
        assert_eq!(blocking.len(), 1);
        assert_eq!(blocking[0].id, "exec");
        db.execute(
            "UPDATE effect_outbox SET state='done' WHERE id='pr-intent'",
            (),
        )
        .await
        .unwrap();
        assert!(blocking_work(&db, "proj", &HashSet::new())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn gate_blocks_on_live_process_and_names_it() {
        // A live in-memory process on one job blocks the move; the surfaced
        // BlockingJob names that job (issue number + node) so the user can act.
        // The other running job with no live process does not block.
        let db = gate_db().await;
        insert_issue(&db, "iss", 7, "active").await;
        insert_job(&db, "job-live", "iss", "running", "builder").await;
        insert_job(&db, "job-idle", "iss", "running", "planner").await;

        let blocking = blocking_work(&db, "proj", &live_set(&["job-live"]))
            .await
            .unwrap();
        assert_eq!(blocking.len(), 1);
        assert_eq!(blocking[0].id, "job-live");
        assert_eq!(blocking[0].issue_number, Some(7));
        assert_eq!(blocking[0].node_name.as_deref(), Some("builder"));
    }

    #[tokio::test]
    async fn channel_key_manifest_covers_private_project_key_columns() {
        let db = migrated_db("channel-key-coverage.db", TURSO_MIGRATIONS.to_vec()).await;
        let private_tables = TABLE_SCOPES
            .iter()
            .filter_map(|(table, scope)| matches!(scope, TableScope::Private(_)).then_some(*table));
        let manifest_tables = CHANNEL_KEY_ADDRESSED
            .iter()
            .map(|spec| spec.table)
            .collect::<HashSet<_>>();

        let mut key_addressed = Vec::new();
        for table in private_tables {
            let columns = db
                .query_all(format!("PRAGMA table_info({table})"), (), |row| row.text(1))
                .await
                .unwrap();
            if columns.iter().any(|column| column == "project_key") {
                key_addressed.push(table);
                assert!(
                    table == "project_routes" || manifest_tables.contains(table),
                    "private table {table} has project_key but is absent from the channel sweep"
                );
            }
        }
        key_addressed.sort_unstable();
        assert_eq!(
            key_addressed,
            [
                "channel_state_card",
                "discord_surface",
                "project_library_trust",
                "project_routes",
                "route_decision_feedback"
            ]
        );
        // `project_routes` is intentionally swept by the routing path because
        // local and team deletion have different route-removal transactions.
    }

    /// A migrated local db seeded with one project (`proj`, key `GATE`).
    async fn gate_db() -> LocalDb {
        let db = migrated_db("gate-local.db", TURSO_MIGRATIONS.to_vec()).await;
        db.execute(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
             VALUES ('ws', 'Workspace', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj', 'ws', 'Gate', 'GATE', '/tmp/gate', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db
    }

    async fn insert_advance_outbox(db: &LocalDb, id: &str, execution_id: &str, state: &str) {
        db.execute(
            "INSERT INTO effect_outbox(id, kind, dedupe_key, state, created_at, updated_at)
             VALUES (?1, 'advance_dag', ?2, ?3, 1, 1)",
            (id.to_string(), execution_id.to_string(), state.to_string()),
        )
        .await
        .unwrap();
    }

    async fn insert_execution(db: &LocalDb, id: &str, issue_id: &str) {
        db.execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES (?1, 'recipe', ?2, 'proj', 'running', 1, 1)",
            (id.to_string(), issue_id.to_string()),
        )
        .await
        .unwrap();
    }

    async fn insert_issue(db: &LocalDb, id: &str, number: i64, status: &str) {
        db.execute(
            "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES (?1, 'proj', ?2, 'Issue', ?3, 1, 1)",
            (id.to_string(), number, status.to_string()),
        )
        .await
        .unwrap();
    }

    async fn insert_job(db: &LocalDb, id: &str, issue_id: &str, status: &str, node_name: &str) {
        db.execute(
            "INSERT INTO jobs(id, issue_id, project_id, status, node_name, created_at, updated_at)
             VALUES (?1, ?2, 'proj', ?3, ?4, 1, 1)",
            (
                id.to_string(),
                issue_id.to_string(),
                status.to_string(),
                node_name.to_string(),
            ),
        )
        .await
        .unwrap();
    }

    fn live_set(ids: &[&str]) -> HashSet<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }
}
