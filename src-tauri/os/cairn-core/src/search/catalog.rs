//! What search covers: every table Cairn's database holds, classified.
//!
//! Search is meant to be the comprehensive first stop, so what it does not
//! cover has to be a decision someone made, not an accident nobody noticed.
//! [`SEARCH_CATALOG`] classifies every table the migrations create as indexed
//! (and as which kind), deferred to a named follow-up, or never indexed and
//! why. Each group names the row of `docs/search.md` ("What search covers")
//! that describes it for a reader deciding where to look. The tests below
//! hold the registry to the schema, to the index's triggers, to the public
//! kinds and to that document, so a new table, a new trigger or a dropped
//! doc row fails the build until it is classified.
//!
//! The catalog answers for tables; [`super::inventory`] answers for every
//! address an agent can read, resource kinds and sources outside the
//! database alike.

use cairn_core_base::storage::retention::is_thread_namespace;

/// Why a table is never indexed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// Secrets or credential-bearing rows.
    Secret,
    /// Machine output with no reader value in search (logs, terminal text).
    Noise,
    /// Text that is indexed, or readable, at another address.
    Derived,
    /// State with no authored text: queues, cursors, caches, ledgers.
    Bookkeeping,
}

/// How search covers one group of tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    /// Indexed as public `kind`, queued by the table's own `search_*`
    /// triggers.
    Indexed { kind: &'static str },
    /// Read into the documents of `parent` (as message recipients are into
    /// messages), and queued as a reproject of `parent` rather than as an
    /// independent search result.
    Within {
        kind: &'static str,
        parent: &'static str,
    },
    /// Not indexed yet: a named follow-up, `why` says what it needs.
    Later { why: &'static str },
    /// Not indexed, by decision.
    Never(Reason),
}

/// One row of the catalog: `class` is the `docs/search.md` row it belongs to.
#[derive(Debug, Clone, Copy)]
pub struct CatalogGroup {
    pub class: &'static str,
    pub coverage: Coverage,
    pub tables: &'static [&'static str],
    pub table_family: Option<fn(&str) -> bool>,
}

const fn indexed(
    class: &'static str,
    kind: &'static str,
    tables: &'static [&'static str],
) -> CatalogGroup {
    CatalogGroup {
        class,
        coverage: Coverage::Indexed { kind },
        tables,
        table_family: None,
    }
}

const fn later(
    class: &'static str,
    why: &'static str,
    tables: &'static [&'static str],
) -> CatalogGroup {
    CatalogGroup {
        class,
        coverage: Coverage::Later { why },
        tables,
        table_family: None,
    }
}

const fn never(
    class: &'static str,
    reason: Reason,
    tables: &'static [&'static str],
) -> CatalogGroup {
    CatalogGroup {
        class,
        coverage: Coverage::Never(reason),
        tables,
        table_family: None,
    }
}

/// The `docs/search.md` row for thread databases, which live outside the
/// main database and are read through `threads::search_rows`.
pub const THREAD_DATABASE_ROWS: &str = "Thread database rows";

/// Every table, classified. Proven exhaustive and free of stale entries by
/// `every_table_is_classified_once`.
pub const SEARCH_CATALOG: &[CatalogGroup] = &[
    // Indexed.
    indexed("Issues", "issue", &["issues", "issue_labels", "labels"]),
    indexed("Issue comments", "comment", &["comments"]),
    indexed("Posts and post comments", "post", &["posts"]),
    indexed("Posts and post comments", "comment", &["post_comments"]),
    indexed("Tenets", "tenet", &["tenets"]),
    indexed("Artifacts", "artifact", &["artifacts"]),
    indexed("Chat transcripts", "chat_turn", &["events"]),
    CatalogGroup {
        class: "Chat transcripts",
        coverage: Coverage::Within {
            kind: "chat_turn",
            parent: "events",
        },
        tables: &["operator_deliveries"],
        table_family: None,
    },
    indexed("Messages", "message", &["messages"]),
    CatalogGroup {
        class: "Messages",
        coverage: Coverage::Within {
            kind: "message",
            parent: "messages",
        },
        tables: &["message_recipients"],
        table_family: None,
    },
    CatalogGroup {
        table_family: Some(is_thread_namespace),
        ..never(
            "Thread records in the application database",
            Reason::Derived,
            &[
                "thread_grant_writes",
                "thread_headlines",
                "thread_intent",
                "thread_journal",
                "thread_objects",
            ],
        )
    },
    // Later: each is a named follow-up of cairn/8484.
    later(
        "Questions to the operator and answers",
        "a `question` kind",
        &["prompts"],
    ),
    later(
        "Thread eras and compaction overviews",
        "an `era` kind",
        &["thread_eras", "thread_compaction_entries"],
    ),
    later(
        "Threads",
        "a `thread` kind for name and jurisdiction",
        &["threads"],
    ),
    later("Buckets", "a `bucket` kind for bucket names", &["buckets"]),
    later(
        "Operator run requests",
        "a rendering for the JSON report",
        &["requests", "request_requesters", "request_report_receipts"],
    ),
    later(
        "Permission asks and decisions",
        "a design for tool-input JSON, shared with chat tool inputs",
        &["permission_requests"],
    ),
    later(
        "Check observations and failures",
        "deduplication by failure signature; one row per test per run",
        &["check_result_observations", "check_test_results"],
    ),
    later(
        "Main-incident evidence",
        "checking whether each body is already an issue comment",
        &["main_incident_evidence"],
    ),
    later(
        "Route decision feedback",
        "a small kind for operator notes",
        &["route_decision_feedback"],
    ),
    later(
        "Wake reasons",
        "a small kind; a handful of rows",
        &["wake_measures", "wake_schedules", "wake_conditions"],
    ),
    later(
        "REPL exchanges",
        "a design shared with chat tool inputs",
        &["repl_exchanges"],
    ),
    later(
        "Inbound channel text",
        "a visibility rule for external channels",
        &["channel_inbound"],
    ),
    later(
        "Operator messages",
        "rows; the table is unused",
        &["operator_messages"],
    ),
    later(
        "Inference draft rationale",
        "a small kind",
        &["inference_draft_summaries"],
    ),
    later(
        "Attachments and images",
        "captions or OCR; file names alone are thin",
        &["attachments", "image_refs"],
    ),
    later(
        "Resource notices",
        "a small kind for authored standing notices",
        &["resource_notices"],
    ),
    // Never.
    never("Tenet revisions", Reason::Derived, &["tenet_revisions"]),
    never(
        "Tenet evidence",
        Reason::Derived,
        &["tenet_evidence", "tenet_evidence_events"],
    ),
    never(
        "Check bookkeeping",
        Reason::Bookkeeping,
        &[
            "check_audit_findings",
            "check_compile_holds",
            "check_deferred_tests",
            "check_in_risk_calibrators",
            "check_in_risk_evaluations",
            "check_in_risk_outcomes",
            "check_lane_adoption_waiters",
            "check_lane_adoptions",
            "check_main_filtered_receipts",
            "check_main_promotions",
            "check_observation_passes",
            "check_observation_relabels",
            "check_pass_backlog_state",
            "check_requests",
            "check_result_cache",
            "check_result_commit_aliases",
            "check_result_workspace_aliases",
            "check_test_roster",
            "check_transport_owners",
            "check_transport_payloads",
            "check_transport_pins",
            "suite_memory_evidence",
            "turn_end_check_attempts",
            "write_check_waves",
        ],
    ),
    never(
        "Notifications",
        Reason::Derived,
        &[
            "operator_notifications",
            "operator_notification_dismissals",
            "parent_wakes",
        ],
    ),
    never(
        "Fact log and route firings",
        Reason::Derived,
        &["fact_log", "fact_log_wakes", "route_firings"],
    ),
    never(
        "Wake subscriptions",
        Reason::Bookkeeping,
        &["wake_subscriptions", "suppressed_wakes"],
    ),
    never("Todos", Reason::Derived, &["todos"]),
    never(
        "Metrics",
        Reason::Derived,
        &[
            "metrics",
            "metric_readings",
            "metric_alert_events",
            "issue_criteria",
        ],
    ),
    never(
        "Execution output",
        Reason::Noise,
        &["job_terminals", "execution_outputs"],
    ),
    never(
        "Service logs and workflow records",
        Reason::Noise,
        &[
            "service_log",
            "workflow_call",
            "workflow_journal",
            "workflow_progress",
            "workflow_run",
        ],
    ),
    never(
        "Bucket objects, blobs and uploads",
        Reason::Noise,
        &["bucket_blobs", "bucket_objects", "bucket_uploads"],
    ),
    never("PR title and body", Reason::Derived, &["merge_requests"]),
    never(
        "Task and launch prompts",
        Reason::Derived,
        &[
            "delegated_packets",
            "prepared_ordinary_launches",
            "prepared_runtime_calls",
        ],
    ),
    never(
        "Queued operator input",
        Reason::Derived,
        &["queued_messages"],
    ),
    never(
        "Message edits and operator deliveries",
        Reason::Derived,
        &["message_replacements"],
    ),
    never(
        "External channel outbound",
        Reason::Derived,
        &["channel_outbound"],
    ),
    never(
        "Stream buffers and injections",
        Reason::Derived,
        &[
            "message_streams",
            "message_stream_chunks",
            "pending_injections",
        ],
    ),
    never(
        "Skill prompts and configurations",
        Reason::Derived,
        &["snapshot_skill_prompts", "skill_configs", "action_configs"],
    ),
    never(
        "Supersession reasons and run errors",
        Reason::Noise,
        &[
            "execution_supersessions",
            "tenet_supersessions",
            "action_runs",
        ],
    ),
    never(
        "Credentials",
        Reason::Secret,
        &[
            "account",
            "account_credential_events",
            "anon_device",
            "authority_grants",
            "authorization_events",
            "disclosure_actions",
            "disclosure_affected_records",
            "disclosure_incidents",
            "executor_enrollment_grants",
            "executor_enrollments",
            "github_app",
            "github_installations",
            "grant_uses",
            "ingress_endpoints",
            "mac_key_forced_removals",
            "object_grant_events",
            "relay_channel",
            "secret_slots",
            "secret_store_escrow_events",
            "security_key_ceremonies",
            "security_key_effect_claims",
            "security_key_events",
            "security_key_proofs",
            "security_keys",
            "served_api_clients",
        ],
    ),
    never(
        "Executor, fleet and model records",
        Reason::Bookkeeping,
        &[
            "executor_absence_incidents",
            "executor_absence_notices",
            "executor_preparation_refusals",
            "executor_reach_history",
            "executor_repairs",
            "inference_deployment_loads",
            "inference_deployment_state",
            "inference_deployments",
            "inference_generated_profiles",
            "inference_generation_replacements",
            "inference_generation_runs",
            "inference_generations",
            "inference_machines",
            "inference_models",
            "inference_pin_moves",
            "inference_profiles",
            "inference_requests",
            "inference_runs",
            "inference_verifications",
            "machine_service_launches",
            "memory_kill_events",
            "model_pins",
            "model_pool_preferences",
            "model_requests",
            "pipe_floor_engagements",
            "pipe_floor_releases",
            "preview_captures",
            "preview_events",
            "previews",
            "placement_defaults",
            "provider_limit_holds",
            "resident_kills_learned",
            "runner_events",
            "usage_window_readings",
        ],
    ),
    never(
        "Embeddings, history tiers and caches",
        Reason::Derived,
        &[
            "archival_blobs",
            "cas_cache",
            "checkpoint_command_cache",
            "ci_logs_cache",
            "codemap_cache",
            "execution_history",
            "history_tier",
            "history_tier_runs",
            "history_tier_sessions",
            "resource_embeddings",
            "session_skyline_cache",
            "session_skyline_cache_chunks",
            "turn_embeddings",
        ],
    ),
    never(
        "Everything else",
        Reason::Bookkeeping,
        &[
            "address_counters",
            "agent_waits",
            "analytics_rollup_backfill_state",
            "app_boot_state",
            "archival_backfill_state",
            "archival_progress",
            "archive_remote_migration",
            // Empty; artifact versions live in `artifacts`.
            "artifact_content",
            "artifact_reads",
            "ask_conditions",
            "attention_push_retirement_backfill",
            "attention_pushes",
            "attention_read_cursors",
            "backup_instance",
            "backup_runs",
            "branch_advance_acceptances",
            "branch_catch_up_events",
            "branch_catch_up_modes",
            "branch_conflict_clock",
            "branch_conflict_episodes",
            "branch_regenerations",
            "cached_result_slimming_state",
            "cairn_schema_migrations",
            "camp_read_cursors",
            "camps",
            "channel_ask_action",
            "channel_ask_resolution",
            "channel_conversation_binding",
            "channel_cursor",
            "channel_state_card",
            "checkpoint_runs",
            "codex_pool_servers",
            "codex_watchdog_leases",
            "codex_watchdog_lifecycle",
            "command_contention_profiles",
            "command_duration_profiles",
            "command_outcome_history",
            "command_resource_profiles",
            "compile_facts",
            "condition_evaluations",
            "config_disables",
            "cut_resume_ledger",
            "cut_resume_pack_backfill",
            "delegated_packet_backfill_state",
            "delivery_receipts",
            "discord_surface",
            "doc_references",
            "effect_outbox",
            "embedding_state",
            "event_read_tokens",
            "event_vibes",
            "execution_agent_edits",
            "execution_gates",
            "execution_queue",
            "execution_queue_closed_incarnations",
            "execution_trigger_sources",
            "executions",
            "executor_leases",
            "feed_cursors",
            "file_changes",
            "headline_read_cursors",
            "held_publications",
            "host_network_episodes",
            "host_offline_relaunches",
            "human_base_merge_policy_events",
            "ingress_events",
            "integrity_sweep_state",
            "issue_endorsements",
            "issue_endorsement_events",
            "issue_duplicate_resolutions",
            "issue_filing_candidates",
            "issue_filing_lookups",
            "issue_workspaces",
            "jj_branch_recoveries",
            "jj_reconcile_incoming_files",
            "jj_reconcile_intents",
            "jj_reconcile_items",
            "jj_reconcile_quarantines",
            "job_artifact_inputs",
            "job_browsers",
            "job_file_activity",
            "job_history_revisions",
            "job_presence",
            "job_repls",
            "jobs",
            "js_cell_state",
            "js_cell_state_owners",
            "landing_allocations",
            "main_cadence_backstop",
            "main_cadence_interruptions",
            "main_cadence_restart_streaks",
            "main_incident_budget",
            "main_incident_fixes",
            "main_incident_sources",
            "main_incidents",
            "merge_attempt_events",
            "merge_queue_batch_lanes",
            "merge_queue_batch_members",
            "merge_queue_batches",
            "merge_queue_entries",
            "merge_queue_events",
            "merge_queue_fixes",
            "merge_queue_incidents",
            "merge_queue_outbox",
            "merge_queue_project_state",
            "merge_request_changed_files_backfill_state",
            "node_scratch_replicas",
            "node_scratches",
            "paced_account_drains",
            "page_calls",
            "parent_headline_cursors",
            "pr_conflict_probes",
            "pr_node_port_fires",
            "pr_publish_attempts",
            "pr_resolution_attributions",
            "pr_submissions",
            "project_learned_requirements",
            "project_library_trust",
            "projects",
            "publication_legs",
            "publications",
            "purpose_debts",
            "quarantined_records",
            "queue_comparisons",
            "queue_overrides",
            "queue_placement_jobs",
            "queue_placements",
            "queue_position_locks",
            "queue_coverage",
            "queue_decisions",
            "queue_seat_losses",
            "queue_summary_cursors",
            "queue_thread_pressure",
            "queue_turn_stop_outbox",
            "queue_turn_stops",
            "queue_unseated_wakes",
            "rebuilds",
            "recipe_option_sets",
            "recipe_resolutions",
            "ref_store_maintenance",
            "ref_store_samples",
            "replay_comparisons",
            "search_reads",
            "outbound_calls",
            "search_results",
            "search_id_watermark",
            "replay_cost_samples",
            "replay_timeout_blockers",
            "request_attempt_carries",
            "request_attempt_members",
            "request_attempts",
            "request_chains",
            "request_cohort_members",
            "request_cohorts",
            "request_facts",
            "request_outbox",
            "request_waiting",
            "resolution_cleanups",
            "resource_surfacings",
            "response_invocations",
            "route_decision_feedback_cursor",
            "run_activity_minutes",
            "run_batch_adopted_outcomes",
            "run_batch_detached",
            // A 14-day re-run cache of tool inputs the transcript already holds.
            "run_batch_payloads",
            "run_batch_requests",
            "run_queue",
            "runs",
            "runtime_admission_cursors",
            "runtime_admission_host_guard",
            "runtime_admission_requests",
            // The index's own queue and backfill cursors.
            "search_backfills",
            "search_outbox",
            "search_source_cursors",
            "service_schedules",
            "session_positions",
            "session_skyline_watermarks",
            "sessions",
            "skill_prompt_sharing_state",
            "skyline_vibe_mutations",
            "storage_census",
            "storage_settings_events",
            "subscription_periods",
            "task_parks",
            "task_stops",
            "tenet_ruling_imports",
            "thread_address_aliases",
            "thread_compaction_marks",
            "thread_compactions",
            "thread_db_grants",
            "thread_era_children",
            "thread_moves",
            "thread_read_positions",
            "thread_services",
            "token_forecast_calibrations",
            "token_forecast_labels",
            "token_forecast_spend",
            "token_rollup",
            "token_rollup_runs",
            "tool_analytics_hourly",
            "tool_invocation_runs",
            "tool_invocations",
            "trigger_accumulator_state",
            "turn_end_tails_owed",
            "turns",
            "fork_landing_upstreams",
            "upstream_contribution_acts",
            "upstream_contribution_activity",
            "upstream_contribution_settlements",
            "upstream_contribution_sources",
            "upstream_contributions",
            "upstream_ledger_coverage",
            "upstream_ledger_cursors",
            "upstream_sync_episodes",
            "vibe_axes",
            "vibe_axis_samples",
            "watchdog_give_up_notices",
            "workspace_config_cadence",
            "workspace_config_cadence_passes",
            "workspaces",
            "write_replay_ledger",
        ],
    ),
];

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::models::SearchContentType;
    use cairn_core_base::storage::{LocalDb, RowExt, ThreadRowSource};

    /// The catalog document every `class` must appear in.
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
                *seen.entry(table).or_default() += 1;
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
            &["injected_stale"],
        ));
        let tables = tables(&db).await;
        assert!(tables.contains("thread_obj_1"));
        let audit = audit(&catalog, &tables);
        assert_eq!(audit.unclassified, ["injected_unclassified"]);
        assert!(audit.duplicated.is_empty());
        assert_eq!(audit.stale, ["injected_stale"]);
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
            .flat_map(|group| group.tables.iter().map(|table| table.to_string()))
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
        // Thread rows come from thread databases, not a main-database table
        // (`thread_databases_yield_rows_only_for_addressable_tables`).
        covered.insert("thread_row");
        // External sources (help, files, library) are not tables either; the
        // inventory (`super::inventory`) accounts for them.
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
