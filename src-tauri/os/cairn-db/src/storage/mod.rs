mod blocking;
pub mod check_in_risk;
pub mod check_passes;
pub mod check_promotions;
pub mod check_request_payloads;
pub mod check_request_writes;
pub mod check_transports;
mod commit_watch;
mod compiled_statements;
pub use compiled_statements::StatementCounts;
mod context_tokens;
mod error;
mod fact_log;
mod failed_dependencies;
mod feed;
mod fold;
mod fold_deferral;
mod fold_health;
mod local_db;
mod migration;
mod migrations;
mod posts;
pub mod project_threads;
mod response_invocations;
mod route_firings;
mod row;
mod run_failures;
pub use run_failures::record_run_failure_conn;
#[cfg(test)]
mod cursor_open_bench;
#[cfg(test)]
mod parked_reader_tests;
#[cfg(test)]
mod queue_metrics_sql_tests;
#[cfg(test)]
mod recipe_rename_migration_tests;
mod runtime_admission;
#[cfg(test)]
mod schema_row_fixture;
mod search_index;
#[cfg(test)]
mod session_last_model_request_tests;
#[cfg(test)]
mod tenet_retirement_migration_tests;
#[cfg(test)]
mod tenet_revisions_migration_tests;
#[cfg(any(test, feature = "test-utils"))]
mod test_template;
#[cfg(test)]
mod turso_null_safe_tests;

#[cfg(any(test, feature = "test-utils"))]
pub mod checkpoint_probe;

pub mod address_lookup;
pub mod address_numbers;
pub mod authority;
pub mod backups;
pub mod box_setup_approval;
pub mod box_setups;
pub mod content_store;
pub mod criteria;
pub mod cut_resume_ledger;
pub mod events;
pub mod executor_leases;
pub mod fork_ledger;
pub mod history_pack;
pub mod host_network;
pub mod installation_moves;
pub mod js_cell_state;
pub mod mac_keys;
pub mod main_incidents;
pub mod message_replacements;
pub mod metrics;
pub mod migration_files;
pub mod pipe_floor;
pub mod plan_audit;
pub mod pr_submissions;
pub mod publications;
pub mod quarantine;
pub mod queue_evidence;
pub mod rebuilds;
pub mod render;
pub mod requests;
pub mod route_feedback;
pub mod secret_slots;
pub mod secret_store_events;
pub mod security_key_ceremonies;
pub mod security_key_effect_claims;
pub mod security_keys;
pub mod served_api;
pub mod session_rollovers;
pub mod skill_prompts;
pub mod skyline_watermarks;
pub mod snapshot;
pub mod tool_calls;
pub mod upstream_contribution_open;
pub mod upstream_contributions;
pub mod usage_readings;
pub mod workspace_export_audit;

pub use blocking::{install_bridge_runtime, panic_message, run_db_blocking};
pub use context_tokens::{get_latest_context_estimate, get_latest_context_token_event};
pub use error::{DbError, DbResult};
pub use fact_log::{
    claim_due_wake as claim_due_fact_wake, claim_for_index, claim_next_queued,
    coalesce_wake as coalesce_fact_wake, coalesce_wake_conn as coalesce_fact_wake_conn,
    count_facts, facts_for_subjects, finish as finish_fact, finish_wake as finish_fact_wake,
    get_fact, get_wakes as get_fact_wakes, hold_wake_until_conn as hold_fact_wake_until_conn,
    insert_fact, latest_fact_for_subject, latest_for_source, latest_per_source,
    list_all_facts_after, list_facts, list_facts_after, prune as prune_facts,
    prune_receipts as prune_delivery_receipts, prune_wakes as prune_fact_wakes,
    raise_wake_level_conn as raise_fact_wake_level_conn, recover_on_start as recover_fact_log,
    requeue_wake as requeue_fact_wake, route_state, set_index_outcome, FactFilter, FactRow,
    FactScope, FactWake, LogDedupe, NewFact, PruneSelector, Recovery, WakeMatch, WakeWindow,
    PASSIVE_PROJECT_FACT_REF_PREFIX,
};
pub use failed_dependencies::{failed_dependency_candidates, failed_dependency_candidates_conn};
pub use feed::{
    FeedAck, FeedHome, FeedHomeKind, FeedPage, FeedSkip, FEED_PAGE_DEFAULT, FEED_PAGE_MAX,
};
pub use fold::{fold_if_due, FoldTally};
pub use fold_deferral::{FoldDeferral, FOLD_DEFERRAL_CAP};
pub use fold_health::{
    degraded_reason, FoldBlocker, FoldEdge, FoldHealthSnapshot, FoldStreak, FoldsFailingClause,
    HolderTally, FOLDS_FAILING_LOG_BYTES, FOLDS_FAILING_LOG_FOR, FOLDS_FAILING_STREAK,
};
pub use local_db::WedgeClause;
pub use local_db::{
    db_set_paths, db_set_size, move_db_set, AdHoc, AdHocRead, Caller, CheckpointReport, DbCall,
    DrainBudget, DrainHolder, DrainReport, HeldPooledWrite, HolderActivity, HolderKind, LocalDb,
    MaintenanceRead, MaintenanceRetry, OverdueHolder, OverdueWriteWaiter, RetryConfig, StuckReason,
    TrackedConnection, TrackedRows, UnconnectedFold, WritePathSnapshot, AD_HOC_REOPEN_WAIT,
    CHECKPOINT_SLOW_AFTER, CHECKPOINT_WEDGE_BACKSTOP, FOLD_AT_LOG_BYTES, PASS_WINDOW,
    READ_STATEMENT_BOUND, SLOT_WAIT_STUCK, SLOW_AD_HOC_READ, WEDGED_FOLDS_BLOCKED,
    WRITE_HELD_STUCK, WRITE_PATH_WEDGED,
};
pub use migration::{
    integrity_sweep_due, integrity_sweep_since_last, repair_index_entry_drift, run_integrity_sweep,
    IntegritySweepOutcome, Migration, MigrationRunner, MigrationStep,
};
pub use migrations::{migration_lineage, TURSO_MIGRATIONS};
pub use posts::PostScope;
pub use response_invocations::{
    count_response_invocations, get_response_invocation, insert_response_invocation,
    list_response_invocations, NewResponseInvocation, ResponseInvocationRecord,
};
pub use route_firings::{
    count_route_firings, firing_snapshot, get_route_firing, has_recent_fact, insert_route_firing,
    interrupt_delivering_firings, list_firings_for_fact, list_firings_for_facts,
    list_route_firings, settle_route_firing, NewRouteFiring, RouteFiringRecord, SNAPSHOT_CHARS,
};
pub use row::TypedRows;
pub use row::{
    next_i64, next_opt_text, next_text, query_opt_i64_conn, query_opt_text_conn, query_text_conn,
    FromDbRow, QueryConn, QueryRows, RowExt,
};
pub use runtime_admission::{
    admission_status, awaiting_launch_run_for_session, call_launch_key, cancel_queued_admission,
    close_pool_server, continue_prepared_pool_launch, delete_pool_servers,
    enqueue_admission_request, enqueue_call_admission, enqueue_prepared_ordinary_launch,
    finish_admission_by_launch_key, get_admission_request, get_admission_request_by_launch_key,
    get_prepared_ordinary_launch, get_prepared_runtime_call, heartbeat_admission,
    host_in_flight_bytes, lane_occupancy, launch_awaits_host, launch_run_id, lease_next_admission,
    lease_next_admission_with_capacity, lease_next_admission_within, list_queued_ordinary_launches,
    list_unsettled_call_admissions, ordinary_launch_key, park_prepared_ordinary_launch,
    pending_launch_run_ids, pending_launch_run_ids_conn, persist_prepared_ordinary_launch,
    pin_leased_claim, pool_server, pool_servers, prepared_launch_capability_for_run,
    prepared_launch_gates, prepared_launch_wait_reason, provider_admission_records,
    readmit_ordinary_launch, reap_expired_admissions, record_paced_refusal, record_pool_server,
    refresh_prepared_cli_gates, renew_admission_leases, repin_prepared_launch_account,
    repoint_pooled_claim, requeue_orphaned_admissions, transition_admission, waiting_supply_jobs,
    withdraw_queued_call_admission, withdraw_queued_ordinary_admission, AdmissionRequest,
    AdmissionStatus, HostMemoryEnvelope, HostOfflineHold, LaneBudget, LaneOccupancy, LaneShortfall,
    LaunchOrigin, LeaseDecision, LeaseRenewal, MemoryPriority, NewAdmissionRequest,
    PoolServerRecord, PreparedLaunchBranch, PreparedOrdinaryLaunch, PreparedRuntimeCall,
    PreparedRuntimeCapability, PreparedRuntimeClass, PreparedRuntimeHostKind,
    PreparedRuntimeHostRequirement, PreparedSessionStart, PreparedUserIdentity,
    ProviderAdmissionOwner, ProviderAdmissionRecord, QueuedOrdinaryLaunch, RuntimeAdmissionReason,
    RuntimeAdmissionState, RuntimeHostIdentity, RuntimeResourceCapacity, RuntimeResourceClaim,
    SharedServerRoom, SpawnWindow, UnsettledCallAdmission, WaitingSupplyJob, WithdrawnAdmission,
    CALL_ADMISSION_WORKSPACE, CODEX_POOL_SERVER_LANE, DEFAULT_URGENT_BURST,
};
pub use search_index::{
    backfill as search_backfill, epoch_seconds, queue_external, queue_external_at, quotes_phrase,
    search_work_due, source_key, without_quotes, DocumentAddress, ExternalDoc, ExternalEntry,
    ExternalOp, ExternalSource, FutureTimestamp, Group, QueryPhrase, QueryTerm, QueryTerms,
    QuotedPhrase, SearchDocumentMeta, SearchIndex, SearchIndexHit, SearchKeyHits, StoredBody,
    ThreadRowDoc, ThreadRowSource, JOB_EVENTS_OUTBOX_TABLE, SEARCH_MIGRATIONS,
    SEARCH_SCHEMA_VERSION, THREAD_ROWS_OUTBOX_TABLE,
};

#[cfg(any(test, feature = "test-utils"))]
pub use content_store::InMemoryContentStore;
pub use content_store::{ContentStore, ContentStoreError, FileContentStore};
#[cfg(any(test, feature = "test-utils"))]
pub use events::event_fixture;
pub use events::{
    build_execution_pack, compress, count_commits_ahead, decompress, list_range_commits,
    range_changed_paths, reconstruct_events, reconstruct_events_reporting, render_range_file_diffs,
    render_range_patch, NodeDiffFile, ObjectStore, RangeCommit, RangeFileSummary, RangePatch,
    Reconstruction, ResolvePathError, CODEC_NONE, CODEC_ZSTD_V1, RECONSTRUCT_BATCH_BYTES,
    RECONSTRUCT_BATCH_ROWS,
};

#[cfg(any(test, feature = "test-utils"))]
pub async fn migrated_test_db(name: &str) -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let file = if name.ends_with(".db") {
        name.to_string()
    } else {
        format!("{name}.db")
    };
    let path = temp.keep().join(file);
    LocalDb::open_migrated_for_test(path).await.unwrap()
}

#[cfg(any(test, feature = "test-utils"))]
pub const TEST_PROJECT_SQL: &str =
    "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
   VALUES ('project', 'default', 'Project', 'project', '/tmp/project', 1, 1);";

pub const PROTECTED_TABLES: &[&str] = &[
    "security_keys",
    "security_key_events",
    "security_key_ceremonies",
    "security_key_proofs",
    "security_key_effect_claims",
    "mac_key_forced_removals",
    "js_cell_state_owners",
    "js_cell_state",
    "box_setups",
];

pub fn protected_table_reason(table: &str) -> &'static str {
    match table {
        "js_cell_state" | "js_cell_state_owners" => {
            "JavaScript cell state is available only through the owning cell's store and load bindings"
        }
        "box_setups" => {
            "it holds hardware text reported by unverified boxes, which is shown only marked as untrusted"
        }
        _ => "it holds credential material",
    }
}

pub fn names_protected_table(sql: &str) -> Option<&'static str> {
    let sql = sql.to_ascii_lowercase();
    PROTECTED_TABLES
        .iter()
        .copied()
        .find(|table| sql.contains(table))
}

pub fn sql_limit(limit: Option<usize>) -> i64 {
    limit
        .and_then(|limit| i64::try_from(limit).ok())
        .unwrap_or(-1)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn race_on_threads<T, F>(racers: impl IntoIterator<Item = F>) -> Vec<T>
where
    T: Send,
    F: FnOnce() -> T + Send,
{
    let racers: Vec<F> = racers.into_iter().collect();
    let barrier = std::sync::Barrier::new(racers.len());
    std::thread::scope(|scope| {
        let running: Vec<_> = racers
            .into_iter()
            .map(|racer| {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    racer()
                })
            })
            .collect();
        running
            .into_iter()
            .map(|racer| {
                racer
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
            .collect()
    })
}

#[cfg(any(test, feature = "test-utils"))]
pub fn race_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn query_plan(db: &LocalDb, sql: &str, binds: Vec<turso::Value>) -> String {
    let sql = format!("EXPLAIN QUERY PLAN {sql}");
    db.read(move |conn| {
        let sql = sql.clone();
        let binds = binds.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, binds).await?;
            let mut steps = Vec::new();
            while let Some(row) = rows.next().await? {
                steps.push(row.text(3)?);
            }
            Ok(steps.join("\n"))
        })
    })
    .await
    .unwrap()
}

#[cfg(any(test, feature = "test-utils"))]
pub fn plan_has_sort(plan: &str) -> bool {
    plan.contains("SORTER") || plan.contains("TEMP B-TREE")
}

#[cfg(test)]
mod plan_has_sort_tests {
    use super::plan_has_sort;

    #[test]
    fn every_engine_spelling_of_a_sort_is_a_sort() {
        for step in [
            "USE SORTER FOR ORDER BY",
            "USE SORTER FOR GROUP BY",
            "USE TEMP B-TREE FOR ORDER BY",
            "UNION USING TEMP B-TREE",
        ] {
            let plan = format!("SEARCH m USING INDEX idx_messages_channel (channel_id=?)\n{step}");
            assert!(plan_has_sort(&plan), "{plan}");
        }
        assert!(!plan_has_sort(
            "SEARCH m USING INDEX idx_messages_channel (channel_id=?)\nSEARCH r USING PRIMARY KEY (rowid=?)"
        ));
    }
}

pub mod census;
pub mod log_census;
pub mod outbox;
pub mod reclaim;
pub mod retention;
