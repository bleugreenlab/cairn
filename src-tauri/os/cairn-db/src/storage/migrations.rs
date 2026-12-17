//! The Turso migration lineage, `TURSO_MIGRATIONS`, and everything derived
//! from it.
//!
//! A migration's identity is written exactly once, as the name of its SQL file.
//! `migration!` below turns that one filename stem into the registered version,
//! the registered name, and the `include_str!` path, so the three can never
//! disagree.
//!
//! Everything composed in this file is frozen history, up to and including
//! migration [`CUTOVER`](super::migration_files::CUTOVER). Every later migration
//! is a file in `turso_migrations/` and nothing else: `build.rs` derives the tail
//! from the directory and each file's `-- lineage:` header (see
//! `storage/migration_files.rs`). Nobody edits the composer, the per-migration
//! macros, or the lineage pin below again; a new migration is authored as
//! `NEXT_name.sql` and numbered by the landing.
//!
//! The per-migration macros carry a `shared_tail_` or `private_` prefix, and many
//! carry a note on why. Both record which database the migration was written
//! for when it was composed, not a distinction this build still draws: the one
//! lineage applies every one of them, in the order `private_lineage!` lists.

// The derived tail: `with_private_tail!`, which closes the lineage's array, and
// the stems it appends (`DERIVED_PRIVATE_TAIL`).
include!(concat!(env!("OUT_DIR"), "/migration_tail.rs"));

/// Registers a private-lineage migration (`turso_migrations/`) from its SQL
/// filename stem.
///
/// The stem — `0205_wake_schedules` — is the whole identity: the version, the
/// name recorded in `cairn_schema_migrations`, and the embedded SQL all come
/// from it. A stem that is not `NNNN_name`, or that names no file, fails the
/// build rather than registering a migration nobody wrote.
///
/// The `rebuild_fk_off:` form registers a table-rebuilding migration and states
/// what the rebuild must preserve; see `Migration::rebuild_fk_off`.
macro_rules! migration {
    ($stem:literal) => {
        Migration::new(
            version_from_stem($stem),
            name_from_stem($stem),
            include_str!(concat!("../../../../turso_migrations/", $stem, ".sql")),
        )
    };
    ($stem:literal, rebuild_fk_off: $verify:expr $(,)?) => {
        Migration::rebuild_fk_off(
            version_from_stem($stem),
            name_from_stem($stem),
            include_str!(concat!("../../../../turso_migrations/", $stem, ".sql")),
            $verify,
        )
    };
}

/// cairn/4898: empties the duration and contention windows learned before the
/// recorder stopped counting failed and empty-selection runs. Both tables are
/// machine-local learning, so this is private like they are.
macro_rules! private_purge_poisoned_duration_profiles {
    () => {
        migration!("0242_purge_poisoned_duration_profiles")
    };
}

/// cairn/5066: how each recent completion of a command ended, per machine, so
/// placement can price a machine by its own same-signature failures. Machine-
/// local observation like the duration profiles, so private like they are.
macro_rules! private_command_outcome_history {
    () => {
        migration!("0265_command_outcome_history")
    };
}

/// cairn/5099: the cairn-inference facet's profiles (then called recipes),
/// deployments and pools, and
/// the bginf link's last read (dropped since, when bginf retired). The orch's
/// own inventory of this installation's machines, so private.
macro_rules! private_inference_records {
    () => {
        migration!("0268_inference_records")
    };
}

/// cairn/4910: the canonical local record of ingress endpoint events, which
/// the fact log's `ingress` rows point at; this install's mirror of the
/// endpoints it minted; the relay skip counter. Replaces the writer-less
/// `webhook_events`. Private: endpoints belong to this install's relay channel.
macro_rules! private_ingress_events {
    () => {
        migration!("0270_ingress_events")
    };
}

/// cairn/5120: which subscription plan each provider account was on, and when,
/// so effective cost can price a past month after an account is removed.
/// Private like the credential history it complements.
macro_rules! private_subscription_periods {
    () => {
        migration!("0273_subscription_periods")
    };
}

/// Machines that could not prepare a project's cells because a setup command
/// was not found there. Describes this installation's own fleet only.
macro_rules! private_executor_preparation_refusals {
    () => {
        migration!("0246_executor_preparation_refusals")
    };
}

/// cairn/4817: the provider sign-in lifecycle journal. Private like the
/// authorization journal it sits beside: an install's credential history is
/// its own.
macro_rules! private_account_credential_events {
    () => {
        migration!("0249_account_credential_events")
    };
}

/// cairn/4978: a thread compaction trigger for a session whose first launch
/// never confirmed. Rebuilds the private-only `thread_compactions` table.
macro_rules! private_thread_compaction_unconfirmed_start_trigger {
    () => {
        migration!("0251_thread_compaction_unconfirmed_start_trigger")
    };
}

/// cairn/4975: the measured size of each project's shared ref store and the
/// operator's per-store prune choice. A ref store is a file on this machine, so
/// both are private.
macro_rules! private_ref_store_maintenance {
    () => {
        migration!("0253_ref_store_maintenance")
    };
}

/// cairn/5194: the runner's own lifecycle facts (runtime stalls, executor
/// generations attaching and detaching, link resets, listener restages) as
/// rows. Facts about this runner process and this machine's links, so private.
macro_rules! private_runner_events {
    () => {
        migration!("0274_runner_events")
    };
}

/// cairn/5085: the shape of each store's Git object database beside its refs,
/// and the `compact` rows of its geometric compaction. Rebuilds the
/// private-only `ref_store_samples` to widen its `kind` CHECK.
macro_rules! private_object_store_maintenance {
    () => {
        migration!(
            "0269_object_store_maintenance",
            rebuild_fk_off: &[RebuildCheck::Conserved("ref_store_samples")]
        )
    };
}

/// Immutable ordinary-session launch inputs waiting in runner-local admission.
macro_rules! private_prepared_ordinary_launches {
    () => {
        migration!("0241_prepared_ordinary_launches")
    };
}

/// cairn/5205: whether a prepared ordinary launch serves an operator or
/// background work, the fact its admission priority is derived from.
macro_rules! private_prepared_ordinary_launch_origin {
    () => {
        migration!("0278_prepared_ordinary_launch_origin")
    };
}

/// cairn/5286: rebuilds the execution-queue journal so its decline-reason CHECK
/// admits `build_volume_absent`. Private for the same reason as the table.
macro_rules! private_execution_queue_build_volume_absent {
    () => {
        migration!("0280_execution_queue_build_volume_absent")
    };
}

/// cairn/4482: purpose items granted to a machine and not yet confirmed dead,
/// so a runner restart cannot forget work a remote machine is still running.
/// Describes this installation's own fleet only.
macro_rules! private_purpose_debts {
    () => {
        migration!("0282_purpose_debts")
    };
}

/// cairn/5379: the embedding model is a setting, so the space stored vectors
/// share is recorded (`embedding_state`), and session positions move to a
/// private table keyed by it. Private like every embedding store.
macro_rules! private_embedding_space {
    () => {
        migration!("0285_embedding_space")
    };
}

/// cairn/5416: an out-of-memory kill of a profiled command records the
/// victim's resident size as a demand floor on that machine context. Private
/// with the rest of `command_resource_profiles`.
macro_rules! private_command_resource_memory_kills {
    () => {
        migration!("0287_command_resource_memory_kills")
    };
}

/// Runner-local recovery journal for the exact remote authority generation held
/// by a team ordinary process and any terminal action still owed to Postgres.
macro_rules! private_team_ordinary_admission_authority {
    () => {
        migration!("0240_team_ordinary_admission_authority")
    };
}

/// Pinning is optional decoration for runner-local channel state cards. Its
/// attempt and error state must not share the card delivery retry budget.
macro_rules! private_state_card_pin_attempts {
    () => {
        migration!("0231_state_card_pin_attempts")
    };
}

/// Recovery floors for contended counters are runner-local jj state. A store
/// path names this installation's store, so these rows never enter team sync.
macro_rules! private_contended_identifier_obligations {
    () => {
        migration!("0228_contended_identifier_obligations")
    };
}

/// CAIRN-4665: canonical execution lineage. `executions.lifecycle` /
/// `fence_generation`, `runs.execution_fence_generation`, and the
/// `execution_supersessions` audit all describe project-scoped executions that
/// a team owns, so this reaches BOTH lineages.
macro_rules! shared_tail_execution_canonical_lineage {
    () => {
        migration!("0230_execution_canonical_lineage")
    };
}

/// CAIRN-4767: a monotonic generation for an issue's resolution, so a resolved
/// attention notice is keyed to the resolution rather than to a whole-second
/// clock. `issues` is shared project state carried by both lineages, so the
/// column is written once and composed into both.
macro_rules! shared_tail_issue_resolution_generation {
    () => {
        migration!("0232_issue_resolution_generation")
    };
}

/// A condition evaluation records whether it routed or blocked, so a condition
/// that routes nowhere leaves an honest row instead of nothing.
/// `condition_evaluations` is project-scoped shared state carried by both
/// lineages, so the column is written once and composed into both.
macro_rules! shared_tail_condition_evaluation_outcome {
    () => {
        migration!("0239_condition_evaluation_outcome")
    };
}

/// cairn/4977: a terminal settled because its process was proven gone records
/// why, since its exit code cannot. `job_terminals` is carried by both lineages,
/// so the column is written once and composed into both.
macro_rules! shared_tail_terminal_exit_reason {
    () => {
        migration!("0252_terminal_exit_reason")
    };
}

// Holds describe unfinished project work, not a runner-local timer.
macro_rules! shared_tail_provider_limit_holds {
    () => {
        migration!("0255_provider_limit_holds")
    };
}

/// cairn/4959: `runs.account_id` records the account a run launched on, and a
/// hold may withhold automatic resume or wait on another account's reset. Both
/// tables are shared project state, so the columns reach both lineages.
macro_rules! shared_tail_provider_limit_failover {
    () => {
        migration!("0260_provider_limit_failover")
    };
}

/// cairn/4936: an answered permission whose job could not be continued records
/// why on the request row, so the refusal is visible where the answer is.
/// `permission_requests` is project-scoped shared state carried by both
/// lineages, so the column is written once and composed into both.
macro_rules! shared_tail_permission_resume_error {
    () => {
        migration!("0250_permission_resume_error")
    };
}

/// cairn/4735: `after:` gates on an execution. `execution_gates` describes
/// ProjectScoped executions and must be readable wherever they live, and the
/// two release columns land on `executions` itself, so the whole change is
/// shared and composes into both lineages.
macro_rules! shared_tail_execution_after_gates {
    () => {
        migration!("0256_execution_after_gates")
    };
}

/// cairn/4735: retire `depends_on` into `after:` gates. Each dependency edge on
/// an issue with an execution becomes a satisfied gate on its newest execution;
/// the rest are dropped with the table. `issue_dependencies` exists in both
/// lineages, so the conversion and the drop are shared.
macro_rules! shared_tail_retire_issue_dependencies {
    () => {
        migration!("0257_retire_issue_dependencies")
    };
}

/// cairn/5175: relabel check observations that took the recording
/// coordinator's platform instead of the claiming machine's, and keep an audit
/// row per correction. Observations are shared project state, so both lineages
/// carry the correction and its record.
macro_rules! shared_tail_check_observation_platform_relabels {
    () => {
        migration!("0272_check_observation_platform_relabels")
    };
}

/// Publication history follows its action run in either database lineage.
macro_rules! shared_tail_pr_publish_attempts {
    () => {
        migration!("0266_pr_publish_attempts")
    };
}

/// cairn/5119: the base-advance sibling lookup seeks its jobs and its open-PR
/// probe instead of scanning, on both tables either lineage carries.
macro_rules! shared_tail_sibling_job_lookup_indexes {
    () => {
        migration!("0267_index_sibling_job_lookup")
    };
}

/// cairn/5126: the artifact version each job was launched with, so a later
/// revision reaches the job as a diff. A consumer job lives wherever its
/// execution does, so the record is carried by both lineages.
macro_rules! shared_tail_job_artifact_inputs {
    () => {
        migration!("0275_job_artifact_inputs")
    };
}

/// cairn/5141: the fast tier's deferred per-test outcome, added beside the
/// CHECK-constrained `check_test_results` rather than by rebuilding it, plus the
/// observation's tier and deferred tally. Additive on tables both lineages carry.
macro_rules! shared_tail_check_deferred_tests {
    () => {
        migration!("0276_check_deferred_tests")
    };
}

/// cairn/5206: the gate census seeks an execution's gates and its supersession
/// record by execution id instead of scanning, on tables both lineages carry.
macro_rules! shared_tail_execution_gates_execution_index {
    () => {
        migration!("0277_index_execution_gates_execution")
    };
}

/// cairn/5304: drop the `check_test_outcomes` view, which Turso could answer
/// only by materializing every test row; readers filter the union per arm.
macro_rules! shared_tail_drop_check_test_outcomes_view {
    () => {
        migration!("0279_drop_check_test_outcomes_view")
    };
}

/// cairn/5337: the operator's durable on/off choice for a job's native provider
/// goal. `jobs` is carried by both lineages, so the column is written once and
/// composed into both.
macro_rules! shared_tail_job_goal_intent {
    () => {
        migration!("0281_job_goal_intent")
    };
}

/// cairn/5224, cairn/5236: the compile fact, one row per attempt to compile a
/// tree. Beside the check results it is read from, so in both lineages.
macro_rules! shared_tail_compile_facts {
    () => {
        migration!("0283_compile_facts")
    };
}

/// cairn/5282: a review wave's plan kept on its attempt row, so a node whose
/// branch has retired still answers `/checks` from the head its lanes were
/// recorded for. `turn_end_check_attempts` is carried by both lineages.
macro_rules! shared_tail_turn_end_check_attempt_plan {
    () => {
        migration!("0284_turn_end_check_attempt_plan")
    };
}

/// cairn/5433: a tenet's reasoning lives in `rationale`, beside the
/// one-sentence statement the operator answers. `tenets` is carried by both
/// lineages.
macro_rules! shared_tail_tenet_rationale {
    () => {
        migration!("0286_tenet_rationale")
    };
}

/// cairn/5396: per-run minutes with model output, the measure behind
/// analytics' agent time. Maintained by a trigger on `events`, which both
/// lineages carry.
macro_rules! shared_tail_run_activity_minutes {
    () => {
        migration!("0288_run_activity_minutes")
    };
}

/// cairn/4987: the base and incoming side a conflict session's committed
/// resolution was resolved against, and the tip and destination of an
/// outstanding take-committed-tip request. `jj_reconcile_items` is carried by
/// both lineages, so the columns are written once and composed into both.
macro_rules! shared_tail_reconcile_resolution_basis {
    () => {
        migration!("0258_reconcile_resolution_basis")
    };
}

/// cairn/4986: routed batch deltas that reached this machine's project store
/// but not their branch, held for republication at the next commit barrier.
/// Private: each row names store paths on this machine.
macro_rules! private_held_publications {
    () => {
        migration!("0259_held_publications")
    };
}

/// cairn/5028: tenets, the human checkpoint for threads, plus the per-project
/// numbering counter and operator-only release policy columns on `projects`.
/// Tenets are ProjectScoped and `projects` is shared, so the whole change lands
/// in both lineages.
macro_rules! shared_tail_tenets {
    () => {
        migration!("0261_tenets")
    };
}

/// cairn/5030: the per-thread ledger of the boot-time import that turned each
/// thread's rulings into migrated tenets. It shares a database with `tenets`
/// so a thread's ledger row commits atomically with the tenets it describes,
/// which puts it in both lineages.
macro_rules! shared_tail_tenet_ruling_imports {
    () => {
        migration!("0262_tenet_ruling_imports")
    };
}

/// cairn/5032: tenet evidence. Concluded work (an issue resolution, a thread
/// era) becomes an evaluation event, and the judged verdicts become evidence
/// rows on the tenets they bear on. Evidence references `tenets`, so both
/// tables are ProjectScoped and land in both lineages.
macro_rules! shared_tail_tenet_evidence {
    () => {
        migration!("0263_tenet_evidence")
    };
}

/// cairn/5064: tenet evidence is judged through `decide`, and each evidence
/// row records how its probability was measured. It alters a ProjectScoped
/// table, so it lands in both lineages.
macro_rules! shared_tail_tenet_evidence_measured_by {
    () => {
        migration!("0264_tenet_evidence_measured_by")
    };
}

/// cairn/5113: a tenet is a yes/no statement. The verdict CHECK changes, so
/// `tenets` is rebuilt; `tenet_evidence` references it, hence foreign keys off.
macro_rules! shared_tail_tenet_statements {
    () => {
        migration!(
            "0271_tenet_statements",
            rebuild_fk_off: &[
                RebuildCheck::Conserved("tenets"),
                RebuildCheck::Conserved("tenet_evidence"),
            ]
        )
    };
}

/// How each execution bound to a machine. Runner-transient state keyed by a
/// runner incarnation, like the workflow journal, so it never syncs to a team
/// replica.
macro_rules! private_execution_queue {
    () => {
        migration!("0235_execution_queue")
    };
}

/// CAIRN-4829: the account a response was served on, journaled with it.
/// `response_invocations` is private, so this is too.
macro_rules! private_response_invocation_account {
    () => {
        migration!("0236_response_invocation_account")
    };
}

/// Rebuilds the execution-queue journal so its decline-reason CHECK admits
/// `project_provisioning`. Private for the same reason as the table.
macro_rules! private_execution_queue_project_provisioning {
    () => {
        migration!("0237_execution_queue_project_provisioning")
    };
}

/// Rebuilds `channel_outbound` so its kind CHECK admits agent-authored
/// `message` rows, and grants the agent-text binding class to existing Discord
/// structural bindings. Both tables are runner-local channel state.
macro_rules! private_channel_agent_messages {
    () => {
        migration!("0238_channel_agent_messages")
    };
}

/// CAIRN-4885: the durable fact log, the runner's route-dispatch queue and the
/// index behind `cairn://p/{project}/events`. Private like `route_firings`,
/// which it extends with the `fact_log_id` join column. Team replication of
/// the log is a deliberate follow-on.
macro_rules! private_fact_log {
    () => {
        migration!("0243_fact_log")
    };
}

/// The route Playground samples the fact log now, so the private
/// `route_fact_samples` table 0169 created is dropped.
macro_rules! private_drop_route_fact_samples {
    () => {
        migration!("0244_drop_route_fact_samples")
    };
}

/// CAIRN-4911: stamp each provider attempt on the runner-local outbound queue,
/// so channel status can tell a current failure from one already sent past.
macro_rules! private_channel_outbound_last_attempt {
    () => {
        migration!("0245_channel_outbound_last_attempt")
    };
}

/// CAIRN-4912: pending and delivered coalesced thread wakes, one per
/// (thread job, source) settle window. Private like the fact log it batches.
macro_rules! private_fact_log_wakes {
    () => {
        migration!("0247_fact_log_wakes")
    };
}

/// cairn/4913: a Posts watch becomes the `{fact: post_created}` fact clause.
/// `wake_subscriptions` is shared schema, so both lineages rewrite their rows;
/// it is an in-place UPDATE, never a rebuild, because the team replica's sync
/// triggers ride on that table.
macro_rules! shared_tail_post_feed_watch_as_fact_clause {
    () => {
        migration!("0248_post_feed_watch_as_fact_clause")
    };
}

/// cairn/4955: a question an operator Compact withdrew carries when and why.
/// `prompts` is shared schema, so both lineages gain the columns additively.
macro_rules! shared_tail_prompt_withdrawal {
    () => {
        migration!("0254_prompt_withdrawal")
    };
}

macro_rules! shared_tail_merge_attempt_journal {
    () => {
        migration!("0220_merge_attempt_journal")
    };
}

macro_rules! shared_tail_human_base_merge_policy {
    () => {
        migration!("0219_human_base_merge_policy")
    };
}

/// CAIRN-4526: numbered branch entities are shared project state, composed with
/// their owning threads and backing jobs.
macro_rules! shared_tail_thread_branches {
    () => {
        migration!("0221_thread_branches")
    };
}

/// CAIRN-4647: durable composer attachments, the one record table images and
/// files share. Project-scoped shared state for the same reason `image_refs` is
/// -- a teammate opening a synced issue must resolve the same addresses -- so it
/// reaches both lineages.
macro_rules! shared_tail_attachments {
    () => {
        migration!("0227_attachments")
    };
}

/// CAIRN-4710: a monotonic per-write revision on `event_vibes`, because a vibe
/// upsert replaces a color in place and so moves neither `COUNT(*)` nor
/// second-resolution `MAX(created_at)`. Both lineages carry `event_vibes` and
/// the derived `session_skyline_cache` whose watermark column this renames, so
/// the change is shared.
macro_rules! shared_tail_event_vibe_revision {
    () => {
        migration!("0229_event_vibe_revision")
    };
}

/// Supersession bookkeeping for an executor credential is runner-local, like
/// the `executor_enrollments` rows it extends: an enrollment binds one machine
/// to this installation and never enters team sync.
macro_rules! private_executor_enrollment_supersession {
    () => {
        migration!("0234_executor_enrollment_supersession")
    };
}

/// Per-call ownership for write replay completion is runner-local, like the
/// replay ledger it extends.
macro_rules! private_write_replay_ownership {
    () => {
        migration!("0222_write_replay_ownership")
    };
}

/// `jobs` loses the fresh-session flag in place via ALTER TABLE DROP COLUMN, so
/// every row is carried and the sync triggers stay intact. Shared because the
/// column exists in both lineages: the private head added it at 0059 and the team
/// head carries it in its 0001 snapshot of `jobs`.
macro_rules! shared_tail_retire_needs_fresh_session {
    () => {
        migration!(
            "0223_retire_needs_fresh_session",
            rebuild_fk_off: &[RebuildCheck::Conserved("jobs")]
        )
    };
}

/// CAIRN-4613: closes the predecessors rotation left reading `open`. Shared
/// because `sessions` is a shared table, so the stale rows exist in both
/// lineages.
macro_rules! shared_tail_close_replaced_sessions {
    () => {
        migration!("0224_close_replaced_sessions")
    };
}

macro_rules! private_thread_automations {
    () => {
        migration!("0217_thread_automations")
    };
}

/// Durable evidence that an app mention reached the relay but named no local project.
macro_rules! private_repair_codex_watchdog_lifecycle_kind {
    () => {
        migration!("0215_repair_codex_watchdog_lifecycle_kind")
    };
}

macro_rules! private_github_relay_unmapped_mentions {
    () => {
        migration!("0213_github_relay_unmapped_mentions")
    };
}

/// Edge-triggered SQL predicates owned by a durable local thread home.
macro_rules! private_wake_conditions {
    () => {
        migration!("0214_wake_conditions")
    };
}

macro_rules! private_channel_state_card {
    () => {
        migration!("0216_channel_state_card")
    };
}

/// CAIRN-4477: retry state for the runner-local outbound channel queue.
macro_rules! private_channel_outbound_retry {
    () => {
        migration!("0211_channel_outbound_retry")
    };
}

/// CAIRN-4398: serve the per-job newest-check-result projection from one
/// check-partitioned recency index. `check_result_cache` is shared project state,
/// so both database lineages compose this migration.
macro_rules! shared_tail_check_result_cache_job_check_recency_index {
    () => {
        migration!("0209_check_result_cache_job_check_recency_index")
    };
}

macro_rules! private_codex_watchdog_ledger {
    () => {
        migration!("0188_codex_watchdog_ledger")
    };
}

/// Reconstructable launch payloads for ephemeral calls waiting in local runtime admission.
macro_rules! private_prepared_runtime_calls {
    () => {
        migration!("0204_prepared_runtime_calls")
    };
}

/// Anchored recurrence rules owned by a durable local thread home.
macro_rules! private_wake_schedules {
    () => {
        migration!("0205_wake_schedules")
    };
}

/// Persisted era summaries for thread seed composition (CAIRN-4302).
macro_rules! private_thread_eras {
    () => {
        migration!("0207_thread_eras")
    };
}

/// CAIRN-4364: parks a channel domain action whose refusal only an operator can
/// lift, so the cadence sweep stops retrying an answer that cannot change.
macro_rules! private_channel_ask_action_park {
    () => {
        migration!("0208_channel_ask_action_park")
    };
}

/// CAIRN-4225: the per-base-commit code map (source inventory + import graph)
/// the workspace map surface reads. Private only -- it is derived wholly from a
/// commit every replica already has, so replicating the projection would buy
/// nothing and cost a payload per merge.
macro_rules! private_codemap_cache {
    () => {
        migration!("0202_codemap_cache")
    };
}

/// Runner-local admission requests and fairness cursor. A private runner is the
/// only authority for these rows; team admission is coordinated by Postgres.
macro_rules! private_runtime_admission {
    () => {
        migration!("0203_runtime_admission")
    };
}

macro_rules! shared_tail_liveness_join_indexes {
    () => {
        migration!("0195_index_liveness_joins")
    };
}

/// CAIRN-4182: `attention_pushes` gains a retired state, so a push whose
/// referent resolved stops being re-resolved forever. The table is
/// ProjectScoped, so the change is written once and composed into both lineages.
macro_rules! shared_tail_attention_push_retirement {
    () => {
        migration!("0196_attention_push_retirement")
    };
}

/// CAIRN-4182: the one-time retirement backfill's keyset cursor. Runner-transient
/// per-install progress, like `analytics_rollup_backfill_state`.
macro_rules! private_attention_push_retirement_backfill {
    () => {
        migration!("0197_attention_push_retirement_backfill")
    };
}

macro_rules! private_posts {
    () => {
        migration!("0194_posts")
    };
}

macro_rules! private_canonical_project_routes {
    () => {
        migration!("0193_canonical_project_routes")
    };
}

macro_rules! shared_tail_canonical_project_keys {
    () => {
        migration!("0191_canonical_project_keys")
    };
}

macro_rules! private_canonical_discord_surface_project_keys {
    () => {
        migration!("0192_canonical_discord_surface_project_keys")
    };
}

macro_rules! private_canonicalize_channel_permission_answers {
    () => {
        migration!("0190_canonicalize_channel_permission_answers")
    };
}

/// CAIRN-3759: `projects` gains `next_thread_number`, the durable allocator for
/// server-assigned thread addresses, mirroring `next_issue_number`. `projects`
/// is carried by both lineages, so the change is written once and composed into
/// both.
macro_rules! shared_tail_project_thread_number {
    () => {
        migration!("0199_project_thread_number")
    };
}

/// CAIRN-4226: the per-job file-touch stream a live workspace map renders.
/// ProjectScoped like `file_changes` and `tool_invocations` beside it — which
/// files a project's agents touched is collaboration data, not one install's
/// telemetry — so the change is written once and composed into both lineages.
macro_rules! shared_tail_job_file_activity {
    () => {
        migration!("0201_job_file_activity")
    };
}

macro_rules! shared_tail_job_presence {
    () => {
        migration!("0210_job_presence")
    };
}

/// Partial index for the sidebar thread unread scan (CAIRN-4331).
macro_rules! shared_tail_thread_unread_scan_index {
    () => {
        migration!("0206_index_thread_unread_scan")
    };
}

/// CAIRN-4195: the local operator's per-thread transcript read cursor. Private
/// only — a read position is one person's on one install, and replicating it
/// would let a teammate's reading clear this operator's unread badge.
macro_rules! private_thread_read_positions {
    () => {
        migration!("0200_thread_read_positions")
    };
}

macro_rules! shared_tail_thread_status_rollup_index {
    () => {
        migration!("0198_index_thread_status_rollup")
    };
}

macro_rules! private_github_relay_key_rotation_time {
    () => {
        migration!("0189_github_relay_key_rotation_time")
    };
}

macro_rules! private_repair_prompts_column_order_parity {
    () => {
        migration!(
            "0186_repair_prompts_column_order_parity",
            rebuild_fk_off: &[RebuildCheck::Conserved("prompts")]
        )
    };
}

macro_rules! private_ask_resolution_provenance {
    () => {
        migration!("0184_ask_resolution_provenance")
    };
}

macro_rules! private_repair_attention_pushes_index_parity {
    () => {
        migration!("0185_repair_attention_pushes_index_parity")
    };
}

macro_rules! shared_tail_issue_authorship {
    () => {
        migration!("0187_issue_authorship")
    };
}

macro_rules! private_channel_ask_resolution {
    () => {
        migration!("0182_channel_ask_resolution")
    };
}

macro_rules! private_channel_conversation_binding {
    () => {
        migration!("0181_channel_conversation_binding")
    };
}

macro_rules! private_discord_surface {
    () => {
        migration!("0180_discord_surface")
    };
}

macro_rules! private_channel_inbound_rejection_reason {
    () => {
        migration!("0176_channel_inbound_rejection_reason")
    };
}

macro_rules! private_github_relay_pending_key {
    () => {
        migration!("0179_github_relay_pending_key")
    };
}

macro_rules! private_github_relay_delivery_health {
    () => {
        migration!("0178_github_relay_delivery_health")
    };
}

use super::migration::{name_from_stem, version_from_stem, RebuildCheck};
use super::Migration;

macro_rules! shared_tail_tool_analytics_hourly {
    () => {
        migration!("0177_tool_analytics_hourly")
    };
}

macro_rules! private_canonicalize_uri_identity_columns {
    () => {
        migration!("0175_canonicalize_uri_identity_columns")
    };
}

macro_rules! shared_tail_lowercase_project_keys {
    () => {
        migration!("0173_lowercase_project_keys")
    };
}

macro_rules! private_lowercase_project_routes {
    () => {
        migration!("0174_lowercase_project_routes")
    };
}

/// CAIRN-3897: make the two logical families sharing check_result_cache explicit.
macro_rules! shared_tail_check_result_cache_row_family {
    () => {
        migration!("0171_check_result_cache_row_family")
    };
}

/// The first migration `private_lineage!` appends after the head (0001..0083).
///
/// Each frozen migration after the head is its own single-expression macro
/// because a `macro_rules!` invocation in array-element position must expand to
/// exactly one expression, not a multi-item list.
macro_rules! shared_tail {
    () => {
        // CAIRN-2188: `execution_history.pack_hash` points at the
        // per-execution range pack in the content store.
        migration!("0084_archival_pack_hash")
    };
}

macro_rules! private_build_change_ride_alongs {
    () => {
        migration!("0170_build_change_ride_alongs")
    };
}

macro_rules! private_route_fact_samples {
    () => {
        migration!("0169_route_fact_samples")
    };
}

/// CAIRN-3810: recency ordering for the semantic lane's turn sweep. `turns` is
/// shared project state, so the index is composed once into both lineages.
macro_rules! shared_tail_turns_created_at_index {
    () => {
        migration!("0163_turns_created_at_index")
    };
}

/// Private-only: an authority grant is this operator's decision about this
/// install and must never replicate to a teammate's machine. See the SQL
/// file's header for why that is an authorization property, not a storage one.
macro_rules! private_authority_grants {
    () => {
        migration!("0166_authority_grants")
    };
}

/// CAIRN-3828: disclosure incidents, their affected-record inventory, and the
/// quarantine that withholds an affected record from serving. Private-only: the
/// inventory maps exactly which records carry a credential, and syncing that map
/// would send a disclosure hint further than the disclosure.
macro_rules! private_authority_attribution {
    () => {
        migration!("0183_authority_attribution")
    };
}

macro_rules! private_disclosure_remediation {
    () => {
        migration!("0172_disclosure_remediation")
    };
}

/// CAIRN-3861: thread ownership was never stamped on a delegated child, so a
/// task a thread spawned could not be listed or opened from the thread pane.
/// Carries the inheritance job creation now performs back over existing rows.
macro_rules! shared_tail_inherit_thread_id_for_child_jobs {
    () => {
        migration!("0167_inherit_thread_id_for_child_jobs")
    };
}

/// CAIRN-3888: durable current arm attempt for turn-end check settlement.
macro_rules! shared_tail_turn_end_check_attempts {
    () => {
        migration!("0168_turn_end_check_attempts")
    };
}

macro_rules! shared_tail_thread_title_retires {
    () => {
        migration!("0160_thread_title_retires")
    };
}

macro_rules! shared_tail_migrate_issue_threads {
    () => {
        migration!("0157_migrate_issue_threads")
    };
}

macro_rules! shared_tail_threads_entity {
    () => {
        migration!("0156_threads_entity")
    };
}

/// CAIRN-3823: one unit for `check_result_cache.ran_at`. The observation
/// projection writes milliseconds; the pre-observation writer wrote seconds.
macro_rules! shared_tail_check_result_cache_ran_at_millis {
    () => {
        migration!("0165_check_result_cache_ran_at_millis")
    };
}

macro_rules! shared_tail_verdict_reuse_facts {
    () => {
        migration!("0155_verdict_reuse_facts")
    };
}

macro_rules! shared_tail_repair_check_observation_public_handle {
    () => {
        migration!("0154_repair_check_observation_public_handle")
    };
}

macro_rules! private_route_firing_content {
    () => {
        migration!("0159_route_firing_content")
    };
}

macro_rules! private_channel_outbound_route_kind {
    () => {
        migration!("0153_channel_outbound_route_kind")
    };
}

macro_rules! shared_tail_rebase_replay_status {
    () => {
        migration!("0150_rebase_replay_status")
    };
}

macro_rules! private_command_contention_profiles {
    () => {
        migration!("0149_command_contention_profiles")
    };
}

macro_rules! private_channel_thread_suppression {
    () => {
        migration!("0148_channel_thread_suppression")
    };
}

macro_rules! shared_tail_check_observation_public_handle {
    () => {
        migration!("0146_add_check_observation_public_handle")
    };
}

macro_rules! shared_tail_pr_resolution_attribution {
    () => {
        migration!("0145_pr_resolution_attribution")
    };
}

macro_rules! private_channel_thread_state {
    () => {
        migration!("0144_channel_thread_state")
    };
}

macro_rules! shared_tail_virtual_reconcile_coordinates {
    () => {
        // `jobs` loses two columns in place via ALTER TABLE DROP COLUMN;
        // `jj_reconcile_items` is copied whole out of its `_legacy` rename. Both
        // carry every row.
        migration!(
            "0118_virtual_reconcile_coordinates",
            rebuild_fk_off: &[
                RebuildCheck::Conserved("jobs"),
                RebuildCheck::Conserved("jj_reconcile_items"),
            ]
        )
    };
}

macro_rules! shared_tail_jj_reconcile_quarantines {
    () => {
        migration!("0116_add_jj_reconcile_quarantines")
    };
}

macro_rules! shared_tail_agent_waits {
    () => {
        migration!("0115_add_agent_waits")
    };
}

/// Canonical pack metadata and durable references.
macro_rules! shared_tail_pack_catalog {
    () => {
        migration!("0112_pack_catalog")
    };
}

/// Terminal rows persist the lifetime lease fence and process generation used by
/// the executor-hosted PTY transport.
macro_rules! shared_tail_terminal_lifetime_lease {
    () => {
        migration!("0113_bind_agent_terminals_to_lifetime_leases")
    };
}

macro_rules! shared_tail_jj_reconcile_intents {
    () => {
        migration!("0114_add_jj_reconcile_intents")
    };
}

/// CAIRN-2270: re-grain token_rollup from the UTC-day floor to the UTC-hour floor
/// (the `day` column becomes `bucket_start`) by dropping and recreating it. The
/// backfill-marker reset that forces the historical fold to re-derive every run
/// into the recreated table is the separate migration
/// 0088_reopen_analytics_backfill, which applies after it.
macro_rules! shared_tail_token_rollup_hourly {
    () => {
        migration!("0087_token_rollup_hourly")
    };
}

/// CAIRN-2251: sync-on-write check result cache, keyed by (project, sealed tree,
/// check name). A project-scoped SHARED table (present in both lineages), so it is
/// written once here and appended last in each lineage. Numbered 0089 to follow
/// main's analytics migrations (0086-0088) after this branch rebased onto #2037.
macro_rules! shared_tail_check_result_cache {
    () => {
        migration!("0089_check_result_cache")
    };
}

/// CAIRN-2281: re-key check_result_cache by each check's impact-scoped input hash
/// (the content of just the files matching its globs) instead of the whole sealed
/// tree, so a commit touching none of a check's inputs reuses its cached verdict.
/// A project-scoped SHARED table change, so it is written once here and appended
/// after 0089 in each lineage.
macro_rules! shared_tail_check_result_input_hash {
    () => {
        migration!("0090_check_result_cache_input_hash")
    };
}

/// CAIRN-2348: add result timestamps to the tool-invocation rollup so duration
/// analytics can derive tool-call wall time from assistant/tool_result event
/// pairs. `tool_invocations` and its watermark table are project-scoped shared
/// tables, so this schema change is appended to both lineages.
macro_rules! shared_tail_tool_invocation_durations {
    () => {
        migration!("0092_tool_invocation_durations")
    };
}

/// CAIRN-2368: add a durable per-job listing index and cached/fresh stamp to
/// check_result_cache. The table is project-scoped shared state, so this append-only
/// migration lands in both lineages; the cache key remains input-hash based.
macro_rules! shared_tail_check_result_job_id {
    () => {
        migration!("0093_check_result_cache_job_id")
    };
}

/// CAIRN-2386: relink first-class PR-node merge request rows from action-run or
/// otherwise dangling ids back to the producing builder job, when that job is an
/// unambiguous match for the PR source branch.
macro_rules! shared_tail_relink_merge_request_jobs {
    () => {
        migration!("0095_relink_merge_request_jobs")
    };
}

/// CAIRN-2460: per-job child-routing mode. `jobs` is a project-scoped shared
/// table, so this append-only ADD COLUMN lands in both lineages. The column
/// carries the resolved `childBase` of the agent node that produced the job.
///
/// DORMANT as of CAIRN-2475: the childBase mechanism was deleted (ambient
/// no-worktree coordinators route their children to the default branch
/// naturally, so the flag was redundant). Nothing reads or writes this column
/// anymore. It is kept in place rather than dropped because `jobs` is a synced
/// shared table, and dropping a column from a synced replica table (the
/// create-new/copy/drop/rename rebuild) is exactly what the sync-safety rules
/// forbid. A nullable, unwritten column is inert at runtime, and the migration
/// stays in the lineage so no already-applied database carries a recorded
/// migration the composed list no longer contains.
macro_rules! shared_tail_jobs_child_base {
    () => {
        migration!("0096_jobs_child_base")
    };
}

/// CAIRN-2476: mark a task job that owns a throwaway ephemeral worktree. `jobs`
/// is a project-scoped shared table, so this append-only ADD COLUMN lands in both
/// lineages. The column is set to 1 for a task delegated by an ambient
/// (no-worktree) parent — such a task gets its own worktree off the default
/// branch, reclaimed when the task job terminalizes — and read back by the
/// finalize reclaim and the worktree GC backstop.
macro_rules! shared_tail_jobs_owns_ephemeral_worktree {
    () => {
        migration!("0097_jobs_owns_ephemeral_worktree")
    };
}

/// CAIRN-2481: schema + workflow-tag carriers for the ephemeral call primitive.
/// `jobs.output_contract` gives node-less runs (ephemeral calls and, going
/// forward, child tasks) a per-run output schema the artifact-write handler can
/// resolve without a recipe node; `runs.label`/`runs.phase` are durable workflow
/// tags. Both `jobs` and `runs` are project-scoped SHARED tables, so this change
/// is written once here and appended after 0097 in each lineage.
macro_rules! shared_tail_call_output_contract {
    () => {
        migration!("0098_call_output_contract_and_run_tags")
    };
}

/// CAIRN-2499: durable phase/log progress timeline for a workflow node, the
/// reader the workflow monitoring panel renders. A project-scoped SHARED table
/// (a new CREATE TABLE), so it is written once here and appended after 0098 in
/// both lineages -- it lives alongside the jobs/runs the monitor joins it with,
/// and its progress syncs so teammates see the panel.
macro_rules! shared_tail_workflow_progress {
    () => {
        migration!("0101_workflow_progress")
    };
}

/// CAIRN-2623: classify a FAILING check's terminal outcome (timeout vs spawn
/// failure vs signal kill) so a slow-but-healthy suite killed at its budget
/// renders AS a timeout, not an opaque `exit -1`. A project-scoped SHARED table
/// ADD COLUMN, written once here and appended after 0101 in both lineages.
macro_rules! shared_tail_check_result_failure_kind {
    () => {
        migration!("0102_check_result_cache_failure_kind")
    };
}

/// CAIRN-2629: stamp the owning machine on an execution. `executions` is a
/// project-scoped SHARED table, so this append-only ADD COLUMN lands in both
/// lineages, written once here and appended after 0102. The synced migration
/// ledger handles a legacy replica (it simply runs 0103 on next open), so unlike
/// the head-snapshot columns (is_workspace) this shared-tail column needs no
/// bespoke runtime repair.
macro_rules! shared_tail_executions_runner_device_id {
    () => {
        migration!("0103_executions_runner_device_id")
    };
}

/// CAIRN-2580: repair invalid empty/root worktree assignments left on historical
/// child jobs. `jobs` is shared, so both private and team replicas apply the same
/// data cleanup and represent these worktree-less records canonically as NULL.
macro_rules! shared_tail_clear_invalid_job_worktree_paths {
    () => {
        migration!("0104_clear_invalid_job_worktree_paths")
    };
}

macro_rules! shared_tail_add_turn_end_reason {
    () => {
        migration!("0105_add_turn_end_reason")
    };
}

macro_rules! shared_tail_index_hot_gui_status_queries {
    () => {
        migration!("0106_index_hot_gui_status_queries")
    };
}
/// CAIRN-2804: retain executor attribution and the runner-local toolchain claim
/// alongside each cached verdict. The cache is shared project state, so this
/// additive migration is composed once into both lineages.
macro_rules! shared_tail_check_result_cache_provenance {
    () => {
        migration!("0109_check_result_cache_provenance")
    };
}

/// CAIRN-3108: index the `(check_name, ran_at, tree_hash)` recency ranking that
/// selects each check's latest verdict. The cache is shared project state, so
/// this index-only migration is composed once into both lineages.
macro_rules! shared_tail_check_result_cache_recency_index {
    () => {
        migration!("0121_check_result_cache_recency_index")
    };
}

/// CAIRN-3167: pin a durable session to its selected provider account. Sessions
/// are shared project state, so this additive migration reaches both lineages.
macro_rules! shared_tail_session_account {
    () => {
        migration!("0122_session_account")
    };
}

/// CAIRN-3152: the durable identity of a REPL. A REPL was registry-only
/// in-memory state, which is why its GUI could not be invalidated and why a dead
/// session became indistinguishable from one that never existed. The row makes it
/// an entity with a lifecycle, and it is project-scoped shared state alongside
/// the jobs it hangs off — so it is written once here and composed into both
/// lineages, exactly like `job_terminals`.
macro_rules! shared_tail_job_repls {
    () => {
        migration!("0123_job_repls")
    };
}

/// CAIRN-3152: the durable REPL transcript, replacing the in-memory 200-entry
/// exchange ring. Project-scoped shared state hanging off `job_repls`, so it is
/// composed into both lineages immediately after it.
macro_rules! shared_tail_repl_exchanges {
    () => {
        migration!("0124_repl_exchanges")
    };
}

/// CAIRN-3112: a terminal is a process inside an execution environment, so its
/// durable fence becomes (holder, incarnation, cell epoch).
macro_rules! shared_tail_rebind_terminals_to_residencies {
    () => {
        migration!("0125_rebind_terminals_to_residencies")
    };
}

/// CAIRN-3232: re-key the active-suspension bound from the job to the call, so
/// a turn can park every one of its concurrent long-running calls instead of
/// only the first. `agent_waits` is project-scoped shared state, so this
/// index-only migration is composed once here and reaches both lineages.
macro_rules! shared_tail_agent_waits_concurrent_calls {
    () => {
        migration!("0126_agent_waits_concurrent_calls")
    };
}

/// CAIRN-3242: the reference rows that give a stored image a human address. The
/// blob's sha256 stays its storage identity in the content store; these rows map
/// a scoped ordinal onto it. Project-scoped shared state — a teammate opening a
/// synced issue must resolve the same image URIs — so it reaches both lineages.
macro_rules! shared_tail_image_refs {
    () => {
        migration!("0127_image_refs")
    };
}

/// CAIRN-3264: the write-replay ledger, which makes a second delivery of one
/// `write` call a no-op instead of a second application of its patch. Host-local
/// delivery state, so it is a private-lineage migration rather than a shared
/// tail — a teammate has no in-flight socket of ours to deduplicate.
macro_rules! private_write_replay_ledger {
    () => {
        migration!("0128_write_replay_ledger")
    };
}

/// CAIRN-3265: ordinary prompt rows used for external MCP input carry an
/// explicit durable-wait owner and one-time consumption marker. Both referenced
/// tables are project-scoped shared state, so both lineages receive the column.
macro_rules! shared_tail_mcp_continuation_prompts {
    () => {
        migration!("0129_mcp_continuation_prompts")
    };
}

/// CAIRN-3293: delete the snapshotted child-attention subscriptions now that the
/// recipient is derived from the parent edge. The table is shared schema, so both
/// lineages converge on having none; it is a no-op wherever none were written.
macro_rules! shared_tail_retire_snapshot_child_wakes {
    () => {
        migration!("0130_retire_snapshot_child_wakes")
    };
}

/// CAIRN-3290: `events(run_id, sequence)` becomes UNIQUE. Repairs the duplicate
/// slots that hand-rolled sequence counters wrote, then constrains the column so
/// a regression fails loudly instead of silently corrupting transcript order.
/// `events` is project-scoped shared state, so both lineages receive it.
macro_rules! shared_tail_unique_event_sequence {
    () => {
        migration!("0131_unique_event_sequence")
    };
}

/// CAIRN-3245: bound the re-execution of an infrastructure-failing check. The
/// consecutive-failure counter and its one-shot escalation stamp live on the
/// cache row whose key is already the suppressed triple, so this is additive to
/// shared project state and composed once into both lineages.
macro_rules! shared_tail_check_result_cache_infra_suppression {
    () => {
        migration!("0132_check_result_cache_infra_suppression")
    };
}

macro_rules! shared_tail_check_result_observations {
    () => {
        migration!(
            "0134_check_result_observations",
            rebuild_fk_off: &[RebuildCheck::Conserved("check_result_cache")]
        )
    };
}

macro_rules! shared_tail_check_definition_provenance {
    () => {
        migration!("0135_check_definition_provenance")
    };
}

/// The conflict diagnostic captured before a rolled-back rebase, plus the
/// incoming change's normalized file inventory. Shared because the reconcile
/// tables it extends are shared; a team replica carries the same data model.
macro_rules! shared_tail_conflict_resolution_sessions {
    () => {
        migration!("0136_conflict_resolution_sessions")
    };
}

/// The discriminator that says what a row in `issues` is: an ordinary issue or a
/// thread. `issues` is a project-scoped table both lineages carry, so the column
/// is written once and composed into both.
macro_rules! shared_tail_issue_kind {
    () => {
        migration!("0138_issue_kind")
    };
}

/// External channel delivery state is tied to this runner's provider process and
/// personal messaging account. It must not replicate into a team database.
macro_rules! private_channel_persistence {
    () => {
        migration!("0137_channel_persistence")
    };
}

/// Rolling compaction state for thread sessions. A thread's compaction is a
/// property of how THIS runner reseeds its local agent session -- the marks are a
/// work queue, and the generations and entries are derivable again from the
/// append-only transcript that stays in the shared tables. None of it is
/// collaboration data a teammate's replica needs.
/// Warmth-stratified execution durations learned from this runner's own
/// executors. Machine-local observation aggregates, safely rebuildable, and
/// never team-replicated -- the same reasoning that keeps
/// `command_resource_profiles` private.
macro_rules! private_command_duration_profiles {
    () => {
        migration!("0143_command_duration_profiles")
    };
}

macro_rules! private_route_firings {
    () => {
        migration!("0152_route_firings")
    };
}

macro_rules! private_response_invocations {
    () => {
        migration!("0151_response_invocations")
    };
}

macro_rules! private_quarantine_saturation_memory_profiles {
    () => {
        migration!("0147_quarantine_saturation_memory_profiles")
    };
}

macro_rules! private_thread_compaction {
    () => {
        migration!("0139_thread_compaction")
    };
}

/// The abandoned-intent state the live-tap channel needs. Channel delivery state
/// never replicates into a team database, so this rebuild stays private.
macro_rules! private_channel_outbound_expired {
    () => {
        migration!("0142_channel_outbound_expired")
    };
}

macro_rules! private_lineage {
    ($($head:expr),* $(,)?) => {
        with_private_tail![
            $($head,)*
            shared_tail!(),
            shared_tail_token_rollup_hourly!(),
            // ── PRIVATE_TAIL ────────────────────────────────────────────────
            // From here on, `private_*` and `shared_tail_*` entries interleave
            // in the order they were written, which is the order they apply.
            //
            // CAIRN-2223: per-machine repository clone path for team projects.
            // The synced `projects.repo_path` is the creator's path and cannot be
            // overwritten by teammates; this private router column is the
            // effective local path on this machine.
            migration!("0085_project_routes_local_path"),
            // CAIRN-2252: one-time marker for the historical analytics-rollup
            // backfill. Per-install runner-transient state (mirrors
            // archival_backfill_state); never synced to a team replica.
            migration!("0086_analytics_rollup_backfill_state"),
            // CAIRN-2270: reopen the one-time historical analytics-rollup backfill
            // so it re-folds every run into the hour-grain token_rollup the shared
            // 0087 migration recreated empty. Private-only: it resets
            // analytics_rollup_backfill_state (migration 0086), which exists only
            // in this lineage.
            migration!("0088_reopen_analytics_backfill"),
            shared_tail_check_result_cache!(),
            shared_tail_check_result_input_hash!(),
            // CAIRN-2277: drop the dead `projects.server_id` column, its FK to the
            // local `servers` table, and then that now-orphaned `servers` table. A
            // rebuild_fk_off because many tables FK-reference `projects(id)` and
            // `projects` itself referenced `servers`. Private-only: the team
            // snapshot schema never carries the local `servers` column/table.
            migration!(
                "0091_drop_projects_server_id_and_servers",
                // `servers` is dropped outright, not rebuilt; `projects` copies
                // every row minus the `server_id` column.
                rebuild_fk_off: &[RebuildCheck::Conserved("projects")]
            ),
            shared_tail_tool_invocation_durations!(),
            shared_tail_check_result_job_id!(),
            // CAIRN-2385: one-time repair marker for historical
            // tool_invocations.result_ts rows. Private-only because the marker
            // table is runner-transient state, not team-replicated data.
            migration!("0094_tool_invocation_result_backfill_state"),
            shared_tail_relink_merge_request_jobs!(),
            shared_tail_jobs_child_base!(),
            shared_tail_jobs_owns_ephemeral_worktree!(),
            shared_tail_call_output_contract!(),
            shared_tail_workflow_progress!(),
            shared_tail_check_result_failure_kind!(),
            shared_tail_executions_runner_device_id!(),
            shared_tail_clear_invalid_job_worktree_paths!(),
            // CAIRN-2487: durable journal for the workflow harness's agent()
            // calls. A per-machine runner-transient replay cache.
            migration!("0099_workflow_journal"),
            // CAIRN-2498: workflow restart durability. workflow_run records the
            // durable spawn params for startup re-dispatch; workflow_call links
            // an in-flight ephemeral call back to its journal key. Both are
            // per-machine runner-transient replay state, like workflow_journal
            // above.
            migration!("0100_workflow_restart_durability"),
            shared_tail_add_turn_end_reason!(),
            shared_tail_index_hot_gui_status_queries!(),
            // Token usage rows and analytics backfill state are local/private.
            // Re-normalize OpenAI-style history and force a complete rollup fold.
            migration!("0107_normalize_openai_token_usage_components"),
            // Executor enrollment grants and credentials establish trust with
            // this runner device. They are host-local identity/credential state,
            // never collaboration data synced into a team replica.
            migration!("0108_executor_enrollment"),
            shared_tail_check_result_cache_provenance!(),
            migration!("0110_executor_enrollment_expiry"),
            // Machine-local resource learning contains executor observations and
            // must never replicate into a team database.
            migration!("0111_command_resource_profiles"),
            shared_tail_pack_catalog!(),
            shared_tail_terminal_lifetime_lease!(),
            shared_tail_jj_reconcile_intents!(),
            shared_tail_agent_waits!(),
            shared_tail_jj_reconcile_quarantines!(),
            // Workflow restart records are runner-local state, so their executor
            // anchor migration belongs to the private lineage with workflow_run.
            migration!("0117_workflow_executor_anchor"),
            shared_tail_virtual_reconcile_coordinates!(),
            migration!("0119_virtual_workflow_coordinates"),
            // CAIRN-3103: cadence marker for the whole-database integrity sweep,
            // which replaced the per-migration integrity_check. Per-install
            // runner-transient state (mirrors archival_backfill_state); never
            // synced to a team replica.
            migration!("0120_integrity_sweep_state"),
            shared_tail_check_result_cache_recency_index!(),
            shared_tail_session_account!(),
            shared_tail_job_repls!(),
            shared_tail_repl_exchanges!(),
            shared_tail_rebind_terminals_to_residencies!(),
            shared_tail_agent_waits_concurrent_calls!(),
            shared_tail_image_refs!(),
            private_write_replay_ledger!(),
            shared_tail_mcp_continuation_prompts!(),
            shared_tail_retire_snapshot_child_wakes!(),
            shared_tail_unique_event_sequence!(),
            shared_tail_check_result_cache_infra_suppression!(),
            // The public name an executor answers to is host-local enrollment
            // state, exactly like the credential beside it, and never
            // collaboration data synced into a team replica.
            migration!("0133_executor_enrollment_names"),
            shared_tail_check_result_observations!(),
            shared_tail_check_definition_provenance!(),
            shared_tail_conflict_resolution_sessions!(),
            // Composition order, not file number, is what applies (see the
            // PRIVATE_TAIL note above). Thread compaction only creates new
            // tables of its own, so its position among the unrelated tail
            // entries around it carries no dependency.
            private_thread_compaction!(),
            private_command_duration_profiles!(),
            private_quarantine_saturation_memory_profiles!(),
            private_channel_persistence!(),
            private_channel_outbound_expired!(),
            private_channel_thread_state!(),
            private_channel_thread_suppression!(),
            shared_tail_issue_kind!(),
            shared_tail_pr_resolution_attribution!(),
            shared_tail_check_observation_public_handle!(),
            shared_tail_repair_check_observation_public_handle!(),
            shared_tail_verdict_reuse_facts!(),
            private_command_contention_profiles!(),
            // Keep the shared rebase state at 0150 before private Response history at 0151.
            shared_tail_rebase_replay_status!(),
            // Response observability is runner-local and intentionally not team replicated.
            private_response_invocations!(),
            private_route_firings!(),
            private_channel_outbound_route_kind!(),
            // Must follow both: it adds columns to `route_firings` and backfills
            // them from `channel_outbound`.
            private_route_firing_content!(),
            shared_tail_threads_entity!(),
            shared_tail_migrate_issue_threads!(),
            migration!("0158_executor_desktop_automation"),
            shared_tail_thread_title_retires!(),
            // Must follow `private_thread_compaction!()`: they alter that table.
            migration!("0140_thread_compaction_seed_bytes"),
            migration!("0141_thread_compaction_capacity_trigger"),
            // Data-only clear of a derived cache. Nothing here is schema, and a
            // stale row would self-heal anyway: an unparseable row is a cache
            // miss that rebuilds in the compact shape.
            migration!("0161_clear_skyline_cache_for_compact_bars"),
            // CAIRN-3810: per-turn semantic vectors backing the search lane.
            // Private-only for the same reason `resource_embeddings` is.
            migration!("0162_turn_embeddings"),
            shared_tail_turns_created_at_index!(),
            // CAIRN-3810: separates the sweep's consent boundary from its
            // reconciliation floor. Private-only, like `turn_embeddings`.
            migration!("0164_turn_embedding_state"),
            shared_tail_check_result_cache_ran_at_millis!(),
            private_authority_grants!(),
            shared_tail_inherit_thread_id_for_child_jobs!(),
            shared_tail_turn_end_check_attempts!(),
            private_route_fact_samples!(),
            private_build_change_ride_alongs!(),
            shared_tail_check_result_cache_row_family!(),
            private_disclosure_remediation!(),
            shared_tail_lowercase_project_keys!(),
            private_lowercase_project_routes!(),
            private_canonicalize_uri_identity_columns!(),
            private_channel_inbound_rejection_reason!(),
            shared_tail_tool_analytics_hourly!(),
            private_github_relay_delivery_health!(),
            private_github_relay_pending_key!(),
            private_discord_surface!(),
            private_channel_conversation_binding!(),
            private_channel_ask_resolution!(),
            private_authority_attribution!(),
            private_ask_resolution_provenance!(),
            private_repair_attention_pushes_index_parity!(),
            private_repair_prompts_column_order_parity!(),
            shared_tail_issue_authorship!(),
            private_codex_watchdog_ledger!(),
            private_github_relay_key_rotation_time!(),
            private_canonicalize_channel_permission_answers!(),
            shared_tail_canonical_project_keys!(),
            private_canonical_discord_surface_project_keys!(),
            private_canonical_project_routes!(),
            private_posts!(),
            shared_tail_liveness_join_indexes!(),
            shared_tail_attention_push_retirement!(),
            private_attention_push_retirement_backfill!(),
            shared_tail_thread_status_rollup_index!(),
            shared_tail_project_thread_number!(),
            private_thread_read_positions!(),
            shared_tail_job_file_activity!(),
            shared_tail_job_presence!(),
            private_codemap_cache!(),
            private_runtime_admission!(),
            private_prepared_runtime_calls!(),
            private_wake_schedules!(),
            shared_tail_thread_unread_scan_index!(),
            private_thread_eras!(),
            private_channel_ask_action_park!(),
            shared_tail_check_result_cache_job_check_recency_index!(),
            private_channel_outbound_retry!(),
            migration!("0212_project_home_indexes"),
            private_github_relay_unmapped_mentions!(),
            private_wake_conditions!(),
            private_repair_codex_watchdog_lifecycle_kind!(),
            private_channel_state_card!(),
            private_thread_automations!(),
            migration!("0218_kind_scoped_device_enrollment"),
            shared_tail_human_base_merge_policy!(),
            shared_tail_merge_attempt_journal!(),
            shared_tail_thread_branches!(),
            private_write_replay_ownership!(),
            shared_tail_retire_needs_fresh_session!(),
            shared_tail_close_replaced_sessions!(),
            migration!("0225_home_prose_index"),
            migration!("0226_executor_repairs"),
            shared_tail_attachments!(),
            private_contended_identifier_obligations!(),
            shared_tail_event_vibe_revision!(),
            shared_tail_execution_canonical_lineage!(),
            private_state_card_pin_attempts!(),
            shared_tail_issue_resolution_generation!(),
            migration!("0233_attention_push_key_lookup"),
            private_executor_enrollment_supersession!(),
            private_execution_queue!(),
            private_response_invocation_account!(),
            private_execution_queue_project_provisioning!(),
            private_channel_agent_messages!(),
            shared_tail_condition_evaluation_outcome!(),
            private_prepared_ordinary_launches!(),
            private_team_ordinary_admission_authority!(),
            private_purge_poisoned_duration_profiles!(),
            private_fact_log!(),
            private_drop_route_fact_samples!(),
            private_channel_outbound_last_attempt!(),
            private_executor_preparation_refusals!(),
            private_fact_log_wakes!(),
            shared_tail_post_feed_watch_as_fact_clause!(),
            private_account_credential_events!(),
            shared_tail_permission_resume_error!(),
            private_thread_compaction_unconfirmed_start_trigger!(),
            shared_tail_terminal_exit_reason!(),
            private_ref_store_maintenance!(),
            shared_tail_prompt_withdrawal!(),
            shared_tail_provider_limit_holds!(),
            shared_tail_execution_after_gates!(),
            shared_tail_retire_issue_dependencies!(),
            shared_tail_reconcile_resolution_basis!(),
            private_held_publications!(),
            shared_tail_provider_limit_failover!(),
            shared_tail_tenets!(),
            shared_tail_tenet_ruling_imports!(),
            shared_tail_tenet_evidence!(),
            shared_tail_tenet_evidence_measured_by!(),
            private_command_outcome_history!(),
            shared_tail_pr_publish_attempts!(),
            shared_tail_sibling_job_lookup_indexes!(),
            private_inference_records!(),
            private_object_store_maintenance!(),
            private_ingress_events!(),
            shared_tail_tenet_statements!(),
            shared_tail_check_observation_platform_relabels!(),
            private_subscription_periods!(),
            private_runner_events!(),
            shared_tail_job_artifact_inputs!(),
            shared_tail_check_deferred_tests!(),
            private_prepared_ordinary_launch_origin!(),
            shared_tail_execution_gates_execution_index!(),
            shared_tail_drop_check_test_outcomes_view!(),
            private_execution_queue_build_volume_absent!(),
            shared_tail_job_goal_intent!(),
            private_purpose_debts!(),
            shared_tail_compile_facts!(),
            shared_tail_turn_end_check_attempt_plan!(),
            private_embedding_space!(),
            shared_tail_tenet_rationale!(),
            private_command_resource_memory_kills!(),
            shared_tail_run_activity_minutes!(),
            // ── DERIVED TAIL ────────────────────────────────────────────────
            // Nothing is composed by hand past the cutover. `with_private_tail!`
            // appends every post-cutover file headed `-- lineage: shared` or
            // `-- lineage: private`, in number order.
        ]
    };
}

/// Every migration this build carries, as the `(version, name)` pairs the
/// runner records in `cairn_schema_migrations` when it applies each one.
///
/// An install's pending database changes are this list minus its ledger, so the
/// update prompt and the rebuild actor's install mode both read it from the
/// build (`cairn-orch migrations --json`) rather than trusting a description.
pub fn migration_lineage() -> Vec<(&'static str, &'static str)> {
    TURSO_MIGRATIONS
        .iter()
        .map(|migration| (migration.version, migration.name))
        .collect()
}

pub const TURSO_MIGRATIONS: &[Migration] = private_lineage![
    migration!("0001_initial_schema"),
    migration!("0002_search_outbox"),
    migration!("0003_seed_default_workspace"),
    migration!("0004_add_issue_dependencies"),
    migration!("0005_change_preview_events"),
    migration!("0006_uri_segments"),
    migration!("0007_add_uri_segment_to_prompts"),
    migration!("0008_add_job_id_to_prompts"),
    migration!("0009_cohere_embeddings"),
    migration!("0010_anon_device"),
    migration!("0011_session_current_pos"),
    migration!("0012_resource_surfacings"),
    migration!("0013_memory_redux"),
    migration!("0014_add_tool_use_id_to_prompts"),
    migration!("0015_add_artifact_confirmed"),
    migration!("0016_remove_ready_status"),
    migration!("0017_messages_delivered_at"),
    migration!("0018_pr_node_port_fires"),
    migration!("0019_merge_request_owner"),
    migration!("0020_add_uri_segment_to_action_runs"),
    migration!("0021_vibe_axes"),
    migration!("0022_add_segments_to_permission_requests"),
    migration!("0023_add_labels"),
    migration!("0024_add_parent_issue"),
    migration!(
        "0025_remove_managers",
        // Five unfiltered rebuilds dropping `manager_id`. The four manager tables
        // are dropped, not rebuilt.
        rebuild_fk_off: &[
            RebuildCheck::Conserved("issues"),
            RebuildCheck::Conserved("jobs"),
            RebuildCheck::Conserved("turns"),
            RebuildCheck::Conserved("messages"),
            RebuildCheck::Conserved("merge_requests"),
        ]
    ),
    migration!("0026_child_side_channel_notices"),
    migration!("0027_session_channel_cursor"),
    migration!("0028_issue_parent_job"),
    migration!("0029_queued_messages"),
    migration!("0030_checkpoint_runs"),
    migration!(
        "0031_drop_dead_chats_table",
        // Only the FK reference to `chats` goes away; `chat_id` survives as a
        // vestigial column and every row is copied.
        rebuild_fk_off: &[
            RebuildCheck::Conserved("runs"),
            RebuildCheck::Conserved("sessions"),
        ]
    ),
    migration!("0032_drop_workspaces_timezone_column"),
    migration!("0033_annotations"),
    migration!("0034_annotation_message_links"),
    migration!("0035_annotation_uri_seq"),
    migration!("0036_wake_subscriptions"),
    migration!("0037_unify_side_channel_notices"),
    migration!(
        "0038_drop_annotation_tables",
        // Three bare `DROP TABLE IF EXISTS`; nothing is rebuilt, so there is
        // nothing to verify.
        rebuild_fk_off: &[]
    ),
    migration!("0039_memory_intake_ledger"),
    migration!("0040_add_is_workspace_to_projects"),
    migration!("0041_memory_triage_batches_and_drop_when_to_use"),
    // Column values transformed in place by CASE expressions; no WHERE filter.
    migration!(
        "0042_memory_scope_node_id_and_status_lattice",
        rebuild_fk_off: &[RebuildCheck::Conserved("memories")]
    ),
    migration!("0043_memory_triage_decision"),
    migration!("0044_jobs_memory_review_state"),
    migration!(
        "0045_memory_canon_v2_consolidation",
        // Deliberately lossy: pre-v2 rows are not copied at all (the new table is
        // created empty) and `memory_triage_issue_memories` is emptied first.
        rebuild_fk_off: &[RebuildCheck::Reshaped("memories")]
    ),
    migration!(
        "0046_memory_review_sent_state",
        // `memory_review_state` value remapped; every row copied.
        rebuild_fk_off: &[RebuildCheck::Conserved("jobs")]
    ),
    migration!("0047_add_message_urgency"),
    migration!("0048_add_event_thinking_tokens"),
    migration!("0049_event_vibes_session_id"),
    migration!("0050_session_skyline_cache_vibe_watermark"),
    migration!("0051_clear_skyline_cache_for_content_bar_decomposition"),
    migration!("0052_clear_skyline_cache_for_visual_height_sizing"),
    migration!("0053_job_pack_anchor"),
    migration!("0054_archival_storage"),
    migration!("0055_archival_backfill_state"),
    migration!("0056_archival_blobs"),
    migration!("0057_event_read_tokens"),
    migration!("0058_terminal_exit_wakes"),
    migration!("0059_jobs_needs_fresh_session"),
    migration!("0060_attention_items"),
    migration!("0061_attention_escalate_at"),
    migration!("0062_attention_fingerprint"),
    migration!("0063_comment_seq"),
    migration!("0064_clear_skyline_cache_for_system_event_filter"),
    migration!("0065_merge_request_is_local"),
    migration!("0066_config_disables"),
    migration!("0067_tool_invocations"),
    migration!("0068_job_browsers"),
    migration!("0069_add_event_cost_usd"),
    migration!("0070_attention_pushes"),
    migration!("0071_attention_push_fingerprint"),
    migration!("0072_merge_request_head_sha"),
    migration!("0073_attention_read_cursors"),
    migration!("0074_drop_attention_ledger"),
    migration!("0075_drop_messages_delivered_at"),
    migration!("0076_terminal_output_wakes"),
    migration!("0077_event_content_change_id"),
    migration!("0078_browser_last_active_at"),
    migration!("0079_index_runs_session_id_created_at"),
    migration!("0080_token_rollup"),
    migration!("0081_drop_runs_backend"),
    migration!("0082_team_routing"),
    // CAIRN-2188: the local read-through cache for content-store objects
    // (packs and blobs fetched by hash). A rebuildable cache: its rows can be
    // dropped and refetched.
    migration!("0083_cas_cache"),
];

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    use tempfile::tempdir;

    use super::*;
    use crate::storage::plan_audit::{explain, Instr, Listing, Object, SchemaView};
    use crate::storage::{DbError, DbResult, LocalDb, MigrationRunner, RowExt};

    // Apply the prefix in lineage order; compare by name so the provisional
    // repair keeps working when its version is bound at landing.
    fn migration_position(name: &str) -> usize {
        TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == name)
            .unwrap()
    }

    #[tokio::test]
    async fn preview_failure_log_backfills_legacy_output() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("preview-log.db"))
            .await
            .unwrap();
        db.execute_batch("CREATE TABLE previews (id TEXT PRIMARY KEY, failure TEXT)")
            .await
            .unwrap();
        let cases = [
            (
                "envelope",
                "Build failed\n[{\"header\":\"cargo build\",\"body\":\"one\\ntwo\"}]".to_owned(),
            ),
            (
                "plain",
                format!("Vite exited\r\n{}last line", "a".repeat(20_000)),
            ),
            ("invalid", "Build failed\n[{\"header\":".to_owned()),
            ("summary", "Already short".to_owned()),
        ];
        for (id, failure) in cases {
            db.execute("INSERT INTO previews VALUES (?1, ?2)", (id, failure))
                .await
                .unwrap();
        }
        let migration = &TURSO_MIGRATIONS[migration_position("preview_failure_log")];
        db.execute_batch(migration.sql()).await.unwrap();
        let rows = db
            .query_all(
                "SELECT failure, failure_log FROM previews ORDER BY id",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        let section = |index: usize| -> serde_json::Value {
            serde_json::from_str(rows[index].1.as_deref().unwrap()).unwrap()
        };
        assert_eq!(rows[0].0, "Build failed");
        assert_eq!(
            section(0),
            serde_json::json!([{"header": "cargo build", "body": "one\ntwo"}])
        );
        assert_eq!(
            section(1),
            serde_json::json!([{"header": "output", "body": "[{\"header\":"}])
        );
        assert_eq!(rows[2].0, "Vite exited");
        assert_eq!(
            section(2),
            serde_json::json!([{"header": "output", "body": format!("{}last line", "a".repeat(16_375))}])
        );
        assert_eq!(rows[3], ("Already short".to_owned(), None));
    }

    async fn seed_restart_rollout(db: &LocalDb, cases: &[(&str, &str, Option<i64>, i64)]) {
        db.execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1)",
            (),
        )
        .await
        .unwrap();
        for &(id, reason, ended, updated) in cases {
            db.execute(
                "INSERT INTO jobs(id, project_id, status, created_at, updated_at)
                   VALUES (?1, 'p', 'pending', 1, 1)",
                (id,),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO sessions(id, job_id, created_at, updated_at)
                   VALUES (?1, ?2, 1, 1)",
                (format!("s-{id}"), id),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
                   VALUES (?1, 'p', ?2, ?3, 'exited', 1, 1)",
                (format!("r-{id}"), id, format!("s-{id}")),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO turns(id, job_id, session_id, run_id, sequence, state, end_reason,
                                   created_at, ended_at, updated_at)
                   VALUES (?1, ?1, ?2, ?3, 1, 'interrupted', ?4, 1, ?5, ?6)",
                (
                    id,
                    format!("s-{id}"),
                    format!("r-{id}"),
                    reason,
                    ended,
                    updated,
                ),
            )
            .await
            .unwrap();
        }
    }

    async fn rollout_events(db: &LocalDb) -> Vec<crate::models::Event> {
        use crate::storage::events::columns::{event_from_row, EVENT_COLUMNS};

        db.query_all(
            format!("SELECT {EVENT_COLUMNS} FROM events ORDER BY id"),
            (),
            event_from_row,
        )
        .await
        .unwrap()
    }

    const ROLLOUT_CORRECTED: &str = "system:restart_resume_rollout_corrected";
    const RESUME_GIVEN_UP: &str = "system:restart_resume_given_up";

    #[tokio::test]
    async fn restart_resume_rollout_corrects_cuts_when_upgrading_directly() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("direct.db"))
            .await
            .unwrap();
        let rollout = migration_position("restart_resume_obligation");
        MigrationRunner::new(TURSO_MIGRATIONS[..rollout].to_vec())
            .run(&db)
            .await
            .unwrap();
        let now = query_i64(&db, "SELECT unixepoch()").await.unwrap();
        seed_restart_rollout(
            &db,
            &[
                ("fresh", "host_restart", Some(now - 5), now - 5),
                ("old", "orphaned_pending", Some(now - 90 * 86400), now),
            ],
        )
        .await;

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        let events = rollout_events(&db).await;
        assert_eq!(events.len(), 2, "no synthetic attempt or other ledger row");
        assert_eq!(events[0].event_type, ROLLOUT_CORRECTED);
        assert_eq!(events[0].turn_id.as_deref(), Some("fresh"));
        assert_eq!(events[1].event_type, RESUME_GIVEN_UP);
        assert_eq!(events[1].turn_id.as_deref(), Some("old"));
        let old: serde_json::Value = serde_json::from_str(&events[1].data).unwrap();
        assert_eq!(old["raw"]["permanent"], true);
        use crate::storage::cut_resume_ledger::{ordered_transitions, Transition};
        assert!(ordered_transitions(&db, "fresh").await.unwrap().is_empty());
        assert!(matches!(
            &ordered_transitions(&db, "old").await.unwrap()[..],
            [(
                _,
                Transition::GiveUp {
                    permanent: true,
                    reported_attempts: Some(0),
                    ..
                }
            )]
        ));
    }

    #[tokio::test]
    async fn restart_resume_rollout_repairs_an_already_applied_migration() {
        use crate::storage::events::{compress, reconstruct_events_reporting, Reconstruction};
        use serde_json::{json, Value};

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("already-applied.db"))
            .await
            .unwrap();
        let rollout = migration_position("restart_resume_obligation");
        let correction = migration_position("correct_restart_resume_rollout");
        MigrationRunner::new(TURSO_MIGRATIONS[..rollout].to_vec())
            .run(&db)
            .await
            .unwrap();
        let applied_at = 1_700_000_000;
        seed_restart_rollout(
            &db,
            &[
                ("boundary", "orphaned_pending", None, applied_at - 3600),
                (
                    "successor",
                    "host_restart",
                    Some(applied_at - 5),
                    applied_at,
                ),
                (
                    "too-old",
                    "host_restart",
                    Some(applied_at - 3601),
                    applied_at,
                ),
                ("crash", "crash", Some(applied_at), applied_at),
            ],
        )
        .await;
        MigrationRunner::new(TURSO_MIGRATIONS[rollout..=rollout].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute(
            "UPDATE cairn_schema_migrations SET applied_at = ?1
               WHERE name = 'restart_resume_obligation'",
            (applied_at,),
        )
        .await
        .unwrap();
        let boundary_id = "restart-resume-legacy-boundary";
        let original = db
            .query_opt_text("SELECT data FROM events WHERE id = ?1", (boundary_id,))
            .await
            .unwrap()
            .unwrap();
        let blob = compress(original.as_bytes()).unwrap();
        let stub = json!({"eventType": RESUME_GIVEN_UP, "archived": "zstd"});
        db.execute(
            "UPDATE events SET data = ?1, data_blob = ?2, storage_mode = 'zstd',
                               codec = 'zstd_v1', created_at = ?3, timestamp = ?3
               WHERE id = ?4",
            (stub.to_string(), blob.clone(), applied_at - 1, boundary_id),
        )
        .await
        .unwrap();
        db.execute_script(
            r#"UPDATE jobs SET status = 'complete', parent_job_id = 'too-old',
                               recipe_node_id = 'delegated-boundary-agent' WHERE id = 'boundary';
               INSERT INTO turns(id, job_id, session_id, run_id, sequence, state, predecessor_id,
                                 created_at, ended_at, updated_at)
                 VALUES ('manual', 'successor', 's-successor', 'r-successor', 2, 'complete',
                         'successor', 1700000001, 1700000001, 1700000001);
               UPDATE jobs SET current_turn_id = 'manual' WHERE id = 'successor';
               INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                  event_type, data, created_at)
                 VALUES ('runtime', 'r-successor', 's-successor', 'successor', 2, 1700000001,
                         'system:restart_resume_given_up',
                         '{"eventType":"system:restart_resume_given_up","raw":{"reason":"runtime","permanent":true}}',
                         1700000001);"#,
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS[rollout + 1..correction].to_vec())
            .run(&db)
            .await
            .unwrap();
        let before = rollout_events(&db).await;
        assert_eq!(before.len(), 5, "three original markers, 0683, and runtime");
        let plan = explain_plan(&db, TURSO_MIGRATIONS[correction].sql()).await;
        assert!(
            plan.iter().any(|line| line.starts_with("SEARCH events ")),
            "the repair must seek events by ID, not scan the event table: {plan:?}"
        );
        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        runner.run(&db).await.unwrap();
        let after = rollout_events(&db).await;
        assert_eq!(after.len(), before.len());
        for (old, new) in before.iter().zip(&after) {
            assert_eq!(
                (
                    &new.id,
                    &new.run_id,
                    &new.session_id,
                    &new.turn_id,
                    new.sequence,
                    new.timestamp,
                    new.created_at
                ),
                (
                    &old.id,
                    &old.run_id,
                    &old.session_id,
                    &old.turn_id,
                    old.sequence,
                    old.timestamp,
                    old.created_at
                ),
            );
            assert_eq!(
                (
                    &new.storage_mode,
                    &new.codec,
                    &new.data_blob,
                    &new.content_commit,
                    &new.content_render_sha,
                    &new.content_change_id
                ),
                (
                    &old.storage_mode,
                    &old.codec,
                    &old.data_blob,
                    &old.content_commit,
                    &old.content_render_sha,
                    &old.content_change_id
                ),
            );
            match new.id.as_str() {
                "restart-resume-legacy-boundary" | "restart-resume-legacy-successor" => {
                    assert_eq!(new.event_type, ROLLOUT_CORRECTED);
                    let mut expected: Value = serde_json::from_str(&old.data).unwrap();
                    expected["eventType"] = json!(ROLLOUT_CORRECTED);
                    assert_eq!(serde_json::from_str::<Value>(&new.data).unwrap(), expected);
                }
                _ => {
                    assert_eq!(new.event_type, RESUME_GIVEN_UP);
                    assert_eq!(new.data, old.data);
                }
            }
        }
        let archived = after
            .into_iter()
            .find(|event| event.id == boundary_id)
            .unwrap();
        assert_eq!(archived.data_blob.as_deref(), Some(blob.as_slice()));
        let mut expected: Value = serde_json::from_str(&original).unwrap();
        assert_eq!(
            expected["raw"]["reason"],
            "cut before the restart-resume ledger existed"
        );
        expected["eventType"] = json!(ROLLOUT_CORRECTED);
        let restored = reconstruct_events_reporting(&db, vec![archived]).await;
        assert_eq!(restored[0].1, Reconstruction::Restored);
        assert_eq!(
            serde_json::from_str::<Value>(&restored[0].0.data).unwrap(),
            expected
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT current_turn_id FROM jobs WHERE id = 'successor'"
            )
            .await
            .unwrap(),
            "manual"
        );
        assert_eq!(
            query_text(&db, "SELECT status FROM jobs WHERE id = 'boundary'")
                .await
                .unwrap(),
            "complete"
        );

        assert!(runner.run(&db).await.unwrap().is_empty());
        assert_eq!(
            query_i64(&db,
                "SELECT COUNT(*) FROM cut_resume_ledger
                  WHERE source_event_id IN ('restart-resume-legacy-too-old', 'cut-resume-legacy-crash')
                    AND kind = 'give_up' AND permanent = 1 AND reported_attempts = 0",
            ).await.unwrap(), 2,
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_rollout_corrected'"
            )
            .await
            .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn cut_resume_ledger_upgrade_decodes_archives_and_preserves_audit() {
        use crate::storage::cut_resume_ledger::{
            ordered_transitions, Transition, ATTEMPT_EVENT, GIVE_UP_EVENT,
            INVALIDATED_RECEIPT_EVENT, OUTAGE_HELD, RECEIPT_EVENT,
        };
        use crate::storage::events::{compress, reconstruct_events_reporting, CODEC_ZSTD_V1};
        use serde_json::json;
        use turso::params;

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("ledger-upgrade.db"))
            .await
            .unwrap();
        let migration = migration_position("cut_resume_ledger");
        MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
            .run(&db)
            .await
            .unwrap();
        seed_restart_rollout(
            &db,
            &[
                ("full", "host_restart", Some(3), 3),
                ("compressed", "host_restart", Some(3), 3),
                ("broken", "crash", Some(3), 3),
                ("rollout", "orphaned_pending", Some(3), 3),
            ],
        )
        .await;
        let put = |turn: &'static str,
                   seq: i64,
                   kind: &'static str,
                   body: String,
                   blob: Option<Vec<u8>>| {
            let db = &db;
            async move {
                let (mode, data, codec) = if blob.is_some() {
                    (
                        "zstd",
                        json!({"eventType": kind, "archived": "zstd"}).to_string(),
                        Some(CODEC_ZSTD_V1),
                    )
                } else {
                    ("full", body, None)
                };
                db.execute(
                    "INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp,
                                         created_at, event_type, data, storage_mode, codec, data_blob)
                     VALUES (?1 || '-' || ?2, 'r-' || ?1, 's-' || ?1, ?1, ?2,
                             70 + ?2, 50, ?3, ?4, ?5, ?6, ?7)",
                    params![turn, seq, kind, data, mode, codec, blob],
                ).await.unwrap();
            }
        };
        for (seq, kind, raw) in [
            (5, RECEIPT_EVENT, json!({})),
            (
                4,
                GIVE_UP_EVENT,
                json!({"reason":"closed", "attempts":1, "permanent":true, "firstAttemptAt":50}),
            ),
            (
                3,
                ATTEMPT_EVENT,
                json!({"outcome": OUTAGE_HELD, "reason":"network off"}),
            ),
            (
                2,
                ATTEMPT_EVENT,
                json!({"attempt":1, "outcome":"held", "reason":"no seat"}),
            ),
            (1, ATTEMPT_EVENT, serde_json::Value::Null),
        ] {
            let body =
                json!({"eventType": kind, "raw": raw, "isError": false, "sessionId": "s-fixture"})
                    .to_string();
            let blob = compress(body.as_bytes()).unwrap();
            put("full", seq, kind, body.clone(), None).await;
            put("compressed", seq, kind, body, Some(blob)).await;
        }
        let bad_json = compress(b"not JSON").unwrap();
        put("broken", 1, ATTEMPT_EVENT, String::new(), Some(bad_json)).await;
        put(
            "broken",
            2,
            ATTEMPT_EVENT,
            String::new(),
            Some(vec![0, 1, 2]),
        )
        .await;
        put(
            "broken",
            3,
            ATTEMPT_EVENT,
            json!({"eventType":ATTEMPT_EVENT,"archived":"zstd"}).to_string(),
            None,
        )
        .await;
        put("rollout", 1, GIVE_UP_EVENT, json!({
            "eventType":GIVE_UP_EVENT, "raw":{"permanent":true,"attempts":0,"reason":"legacy closure"}
        }).to_string(), None).await;
        let invalid_blob = compress(
            json!({"eventType":RECEIPT_EVENT,"raw":{}})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        put(
            "rollout",
            2,
            RECEIPT_EVENT,
            String::new(),
            Some(invalid_blob.clone()),
        )
        .await;
        put(
            "rollout",
            3,
            RECEIPT_EVENT,
            json!({"eventType":RECEIPT_EVENT,"raw":{}}).to_string(),
            None,
        )
        .await;
        let corrected = "system:restart_resume_rollout_corrected";
        put(
            "rollout",
            4,
            corrected,
            json!({"eventType":corrected,"raw":{"permanent":true}}).to_string(),
            None,
        )
        .await;

        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        // A database write failure (unlike malformed history) aborts both the
        // exclusive backfill and the applied-version record.
        db.execute_batch(
            "CREATE TRIGGER reject_receipt_relabel BEFORE UPDATE OF event_type ON events
              WHEN OLD.id = 'rollout-2'
              BEGIN SELECT RAISE(ABORT, 'reject test relabel'); END;",
        )
        .await
        .unwrap();
        assert!(runner
            .run(&db)
            .await
            .unwrap_err()
            .to_string()
            .contains("reject test relabel"));
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'cut_resume_ledger'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM cairn_schema_migrations WHERE name = 'cut_resume_ledger'"
            )
            .await
            .unwrap(),
            0
        );
        db.execute_batch("DROP TRIGGER reject_receipt_relabel;")
            .await
            .unwrap();

        runner.run(&db).await.unwrap();
        let plan = db
            .query_all(
                format!(
                    "EXPLAIN QUERY PLAN {}",
                    crate::storage::cut_resume_ledger::HOT_BACKFILL_SQL
                ),
                (ATTEMPT_EVENT,),
                |row| row.text(3),
            )
            .await
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("SEARCH e") && line.contains("idx_events_type_run")),
            "{plan:?}"
        );
        let full = ordered_transitions(&db, "full").await.unwrap();
        assert_eq!(full, ordered_transitions(&db, "compressed").await.unwrap());
        assert!(matches!(&full[..], [
            (50, Transition::Attempt { ordinal: None, outcome: None, .. }),
            (50, Transition::Attempt { ordinal: Some(1), .. }),
            (50, Transition::Attempt { ordinal: None, outcome: Some(outcome), .. }),
            (50, Transition::GiveUp { permanent: true, reported_attempts: Some(1), first_attempt_at: Some(50), .. }),
            (50, Transition::Receipt),
        ] if outcome == OUTAGE_HELD));
        let broken = ordered_transitions(&db, "broken").await.unwrap();
        assert_eq!(broken.len(), 3);
        assert!(broken
            .iter()
            .all(|(_, row)| matches!(row, Transition::Unreadable(_))));
        assert!(matches!(
            &ordered_transitions(&db, "rollout").await.unwrap()[..],
            [(
                50,
                Transition::GiveUp {
                    permanent: true,
                    reported_attempts: Some(0),
                    ..
                }
            )]
        ));
        let events: Vec<_> = rollout_events(&db)
            .await
            .into_iter()
            .filter(|event| event.id == "rollout-2" || event.id == "rollout-3")
            .collect();
        assert_eq!(events.len(), 2);
        assert!(events
            .iter()
            .all(|event| event.event_type == INVALIDATED_RECEIPT_EVENT));
        assert_eq!(
            events[0].data_blob.as_deref(),
            Some(invalid_blob.as_slice())
        );
        for (event, _) in reconstruct_events_reporting(&db, events).await {
            let envelope: serde_json::Value = serde_json::from_str(&event.data).unwrap();
            assert_eq!(envelope["eventType"], INVALIDATED_RECEIPT_EVENT);
            assert_eq!(envelope["raw"], json!({}));
        }
        db.execute("DELETE FROM events WHERE id = 'full-1'", ())
            .await
            .unwrap();
        assert_eq!(ordered_transitions(&db, "full").await.unwrap(), full);
        assert!(runner.run(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cut_resume_pack_upgrade_hydrates_only_the_eligible_episode() {
        use crate::storage::cut_resume_ledger::{
            hydrate_packed_history, ordered_transitions, Transition,
        };
        use crate::storage::history_pack::testing::{publish_for_test, seed_fixture_execution};

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("ledger-pack-upgrade.db"))
            .await
            .unwrap();
        let migration = migration_position("cut_resume_ledger");
        MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
            .run(&db)
            .await
            .unwrap();
        seed_fixture_execution(&db, "ledger-pack").await;
        db.execute_script(
            "UPDATE turns SET state = 'interrupted', end_reason = 'crash' WHERE id IN ('turn-1', 'turn-2');
             UPDATE jobs SET current_turn_id = 'turn-2' WHERE id = 'job-1';
             INSERT INTO jobs(id, execution_id, project_id, status, recipe_node_id, created_at, updated_at)
                VALUES ('job-terminal', 'exec-1', 'p', 'complete', 'terminal', 1, 1);
             INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                VALUES ('sess-terminal', 'job-terminal', 'active', 1, 1);
             INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
                VALUES ('run-terminal', 'p', 'job-terminal', 'sess-terminal', 'exited', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, end_reason, created_at, updated_at)
                VALUES ('turn-terminal', 'sess-terminal', 'run-terminal', 'job-terminal', 1, 'interrupted', 'crash', 1, 1);
             UPDATE jobs SET current_turn_id = 'turn-terminal' WHERE id = 'job-terminal';
             INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, created_at, event_type, data)
             SELECT 'ledger-' || id, run_id, session_id, id, 101, 25, 25, 'system:restart_resume_attempt',
                    json_object('eventType', 'system:restart_resume_attempt',
                                'raw', json_object('attempt', 1, 'outcome', 'held', 'reason', 'no seat'))
               FROM turns WHERE id IN ('turn-1', 'turn-2', 'turn-terminal');"
        ).await.unwrap();
        publish_for_test(&db, "exec-1").await;
        db.mark_history_evicted();
        db.execute_script(
            "UPDATE history_tier SET evicted_at = 30;
             DELETE FROM events WHERE run_id IN ('run-1', 'run-2', 'run-terminal');
             UPDATE jobs SET status = 'idle' WHERE id = 'job-1';",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        assert!(
            ordered_transitions(&db, "turn-2").await.is_err(),
            "an evicted eligible cut is not empty"
        );
        assert!(
            ordered_transitions(&db, "turn-1").await.unwrap().is_empty(),
            "a cut outside the head episode is not rebuilt"
        );
        assert!(
            ordered_transitions(&db, "turn-terminal")
                .await
                .unwrap()
                .is_empty(),
            "a terminal job's cut cannot re-enter recovery"
        );
        let hash = query_text(&db, "SELECT content_hash FROM history_tier")
            .await
            .unwrap();
        db.execute("UPDATE history_tier SET content_hash = 'missing-pack'", ())
            .await
            .unwrap();
        hydrate_packed_history(&db).await.unwrap();
        assert!(matches!(
            ordered_transitions(&db, "turn-2").await,
            Err(DbError::CutResumePackPending(turn)) if turn == "turn-2"
        ));
        db.execute("UPDATE history_tier SET content_hash = ?1", (hash,))
            .await
            .unwrap();
        hydrate_packed_history(&db).await.unwrap();
        assert!(
            matches!(&ordered_transitions(&db, "turn-2").await.unwrap()[..],
            [(25, Transition::Attempt { ordinal: Some(1), reason: Some(reason), .. })] if reason == "no seat")
        );
        assert!(ordered_transitions(&db, "turn-1").await.unwrap().is_empty());
        hydrate_packed_history(&db).await.unwrap();
        assert_eq!(ordered_transitions(&db, "turn-2").await.unwrap().len(), 1);
    }

    /// Runs on a disposable, writable clone, never a runner or seed database.
    #[tokio::test]
    #[ignore = "requires CAIRN_MEASURE_DB pointing to a disposable preview seed clone"]
    async fn rehearse_cut_resume_ledger_upgrade() {
        let path = std::env::var_os("CAIRN_MEASURE_DB").expect("preview seed clone path");
        let db = LocalDb::open(path).await.unwrap();
        let migration = migration_position("cut_resume_ledger");
        MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
            .run(&db)
            .await
            .unwrap();
        let applied = db.query_all(
            "SELECT event_type, storage_mode, COUNT(*) FROM events
              WHERE event_type IN ('system:restart_resume_attempt', 'system:restart_resume_given_up',
                                   'system:restart_resume_told')
              GROUP BY event_type, storage_mode",
            (), |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        ).await.unwrap();
        let started = std::time::Instant::now();
        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        let upgraded = runner.run(&db).await.unwrap();
        let elapsed = started.elapsed();
        assert!(upgraded
            .iter()
            .any(|name| name.ends_with("_cut_resume_ledger")));
        let unreadable = query_i64(
            &db,
            "SELECT COUNT(*) FROM cut_resume_ledger WHERE kind = 'unreadable'",
        )
        .await
        .unwrap();
        let pending = query_i64(&db, "SELECT COUNT(*) FROM cut_resume_pack_backfill")
            .await
            .unwrap();
        let migrated = db
            .query_all(
                "SELECT e.event_type, e.storage_mode, COUNT(*) FROM events e
               JOIN cut_resume_ledger l ON l.source_event_id = e.id
              GROUP BY e.event_type, e.storage_mode",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        let corrected = query_i64(&db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_rollout_corrected'").await.unwrap();
        let invalidated = query_i64(&db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_receipt_invalidated'").await.unwrap();
        eprintln!("events read by kind and shape: {applied:?}; migrated by audit type and shape: {migrated:?}; unreadable={unreadable}; invalidated_receipts={invalidated}; corrected_rollout={corrected}; pending pack mappings={pending}; cut ledger migration elapsed={elapsed:?}; applied={upgraded:?}");
        assert!(runner.run(&db).await.unwrap().is_empty());
    }

    /// The name half of every `version_name` entry `MigrationRunner::run` reports.
    ///
    /// The lineage pin below lists names rather than full stems on purpose.
    /// What they exist to catch is a silent change in apply ORDER or MEMBERSHIP,
    /// and neither is derivable from the registry: order here is authored, not
    /// ascending. The private tail interleaves shared-tail migrations with
    /// private-only ones in the order they were written, so several pairs run out
    /// of numeric order by design, and no computation over the registry can tell a
    /// correct order from one somebody quietly changed. Versions are the opposite
    /// — wholly derivable, and already checked twice over: `migration!` splits
    /// each one out of its filename at compile time, and `check:migrations` proves
    /// the files have unique numbers and are each registered. Restating them
    /// here would buy nothing and would mean that renumbering a migration, routine
    /// while the version is a globally contended counter, had to be retyped in
    /// every entry below.
    fn applied_names(applied: &[String]) -> Vec<&str> {
        applied
            .iter()
            .map(|entry| {
                entry
                    .split_once('_')
                    .expect("the runner reports applied migrations as version_name")
                    .1
            })
            .collect()
    }

    /// Every migration is registered exactly once in each lineage it belongs to.
    ///
    /// Nothing else checks this. `MigrationRunner::run` skips a version it has
    /// already recorded, so a migration composed into one lineage twice applies
    /// once and the lineage pins stay byte-identical to a correct registry;
    /// `check:migrations` collects registrations into a set, where the duplicate
    /// collapses too. A lineage is assembled from per-migration macros whose
    /// invocation says nothing about where else it is invoked, so composing one
    /// twice is an easy edit to make and, until this test, an invisible one.
    ///
    /// Names are held to the same rule as versions because the lineage pins
    /// identify migrations by name; two migrations sharing one would make those
    /// pins ambiguous about which had moved.
    #[test]
    fn each_migration_is_registered_once_per_lineage() {
        let lineage = "private";
        let registry = TURSO_MIGRATIONS;
        for (field, values) in [
            (
                "version",
                registry.iter().map(|m| m.version).collect::<Vec<_>>(),
            ),
            (
                "name",
                registry.iter().map(|m| m.name()).collect::<Vec<_>>(),
            ),
        ] {
            let mut sorted = values;
            sorted.sort_unstable();
            let mut duplicates = sorted
                .windows(2)
                .filter(|pair| pair[0] == pair[1])
                .map(|pair| pair[0])
                .collect::<Vec<_>>();
            duplicates.dedup();

            assert!(
                duplicates.is_empty(),
                "the {lineage} lineage registers {field} more than once: {duplicates:?}"
            );
        }
    }

    /// The post-cutover stems one lineage takes, read from the directory at test
    /// time through the same grammar `build.rs` used, so the compiled tail is
    /// checked against the files rather than against itself.
    fn directory_tail() -> Vec<String> {
        let directory =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../turso_migrations");
        let mut files: Vec<(String, String)> = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (
                    entry.file_name().to_string_lossy().into_owned(),
                    std::fs::read_to_string(entry.path()).unwrap_or_default(),
                )
            })
            .collect();
        files.sort();
        crate::storage::migration_files::derive_tail(&files)
            .unwrap()
            .into_iter()
            .map(|migration| migration.stem)
            .collect()
    }

    /// Holds an applied lineage to its frozen pin, then its tail to the
    /// directory.
    ///
    /// The pin is history: every migration up to the cutover, in the order the
    /// lineage composes them. Nothing is added to it again. Every migration after
    /// it is a file appended in number order
    /// (provisional `NEXT` stems last); the tail is asserted against the
    /// directory rather than written down here, which is what lets two branches
    /// add migrations without touching one shared line.
    #[track_caller]
    fn assert_lineage_pin(lineage: &str, applied: &[String], pinned: &[&str]) {
        let names = applied_names(applied);
        assert!(
            names.len() >= pinned.len(),
            "the {lineage} lineage applies {} migrations but its frozen history pins {}",
            names.len(),
            pinned.len()
        );
        assert_eq!(
            &names[..pinned.len()],
            pinned,
            "the {lineage} lineage's frozen history changed. Migrations up to {:04} are composed \
             by hand and pinned here, and neither is edited again; a new migration is a \
             `NEXT_name.sql` file with a `-- lineage:` header",
            crate::storage::migration_files::CUTOVER
        );
        // The runner applied every registered migration once, in registry
        // order, so the tail's stems are the registry's past the pin.
        let registry = TURSO_MIGRATIONS;
        let registered: Vec<String> = registry
            .iter()
            .map(|migration| format!("{}_{}", migration.version(), migration.name()))
            .collect();
        assert_eq!(applied, registered);
        let tail: Vec<String> = registry[pinned.len()..]
            .iter()
            .map(|migration| {
                if crate::storage::migration::is_provisional_version(migration.version()) {
                    migration.version().to_string()
                } else {
                    format!("{}_{}", migration.version(), migration.name())
                }
            })
            .collect();
        assert_eq!(
            tail,
            directory_tail(),
            "the {lineage} lineage's derived tail is not the post-cutover files of \
             turso_migrations/ in number order"
        );
    }

    /// The compiled tail lists exactly what the directory holds, so a build that
    /// missed a new file (a stale `build.rs` run) fails here.
    #[test]
    fn the_compiled_tail_is_the_directory() {
        assert_eq!(DERIVED_PRIVATE_TAIL, directory_tail().as_slice());
        let registered: Vec<&str> = TURSO_MIGRATIONS
            .iter()
            .rev()
            .take(DERIVED_PRIVATE_TAIL.len())
            .map(|migration| migration.name())
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        let expected: Vec<&str> = DERIVED_PRIVATE_TAIL
            .iter()
            .map(|stem| stem.split_once('_').map_or(*stem, |(_, name)| name))
            .collect();
        assert_eq!(registered, expected);
    }

    /// The full private lineage applied to a fresh database, copied from the
    /// run's migrated template rather than replayed.
    ///
    /// That the runner applies every registered migration once, in registry
    /// order, and which migrations those are, is
    /// `private_migrations_apply_in_order`'s replay and pin, so adding a
    /// migration fails that one test rather than every test that merely needs
    /// the real schema.
    async fn migrated_db() -> DbResult<LocalDb> {
        let temp = tempdir()?;
        let path = temp.keep().join("cairn-real-turso-schema.db");
        let db = LocalDb::open_migrated_for_test(path).await?;
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('projects') WHERE name='human_base_merge_policy'"
            )
            .await?,
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='merge_attempt_events'"
            )
            .await?,
            1
        );
        Ok(db)
    }

    #[tokio::test]
    async fn shared_thread_records_preserve_thread_local_behavior() {
        use cairn_uri::{CairnResource, ThreadHome};

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-records.db"))
            .await
            .unwrap();
        let (before, tail) = TURSO_MIGRATIONS.split_at(
            TURSO_MIGRATIONS
                .iter()
                .position(|migration| migration.name() == "thread_records")
                .unwrap(),
        );
        MigrationRunner::new(before.to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','alpha','/tmp/alpha',1,1),
                      ('q','default','Q','beta','/tmp/beta',1,1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('parent','p','parent',1,1), ('other','q','probe',1,1);
             INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES ('child','p','probe','parent',1,1);",
        )
        .await
        .unwrap();
        MigrationRunner::new(vec![tail[0]]).run(&db).await.unwrap();

        for (thread_id, project, home) in [
            ("parent", "alpha", ThreadHome::top("parent")),
            ("child", "alpha", ThreadHome::nested("parent", "probe")),
            ("other", "beta", ThreadHome::top("probe")),
        ] {
            let expected = CairnResource::ThreadDb {
                project: project.into(),
                home,
            }
            .to_uri();
            let actual = db
                .query_opt_text(
                    "SELECT db_root FROM thread_db_roots WHERE thread_id = ?1 AND project = ?2",
                    crate::turso::params![thread_id, project],
                )
                .await
                .unwrap();
            assert_eq!(actual.as_deref(), Some(expected.as_str()));
        }

        let tables = [
            "thread_intent",
            "thread_journal",
            "thread_headlines",
            "thread_grant_writes",
            "thread_objects",
        ];
        for table in tables {
            let sql = format!("SELECT count(*) FROM {table}");
            assert_eq!(
                db.query_opt_i64(&sql, ()).await.unwrap(),
                Some(0),
                "{table}"
            );
        }

        db.execute_script(
            "INSERT INTO thread_intent(thread_id, id) VALUES ('child',1), ('other',1);
             INSERT INTO thread_journal(thread_id,id,kind,note)
               VALUES ('child',1,'watch','child watch'), ('other',1,'watch','other watch');
             UPDATE thread_intent SET current_intent='changed' WHERE thread_id='child' AND id=1;
             UPDATE thread_journal SET resolution='done' WHERE thread_id='child' AND id=1;
             INSERT INTO thread_headlines(thread_id,id,ts,line,ref,until)
               VALUES ('child',1,'2026-01-01T00:00:00Z','retired','https://example.org','2026-01-01T00:00:00Z');
             WITH RECURSIVE ids(n) AS (SELECT 2 UNION ALL SELECT n+1 FROM ids WHERE n<11)
               INSERT INTO thread_headlines(thread_id,id,line,ref,until)
                 SELECT 'child',n,'live','https://example.org','9999-01-01T00:00:00Z' FROM ids;
             INSERT INTO thread_headlines(thread_id,id,line,ref)
               VALUES ('other',1,'other','https://example.org');
             INSERT INTO thread_grant_writes(thread_id,id,grant_id,issue,node,table_name,action,changed)
               VALUES ('child',1,'g','i','node','journal','update',1),
                      ('other',1,'g','i','node','journal','update',1);
             INSERT INTO thread_objects(thread_id,kind,name)
               VALUES ('child','table','Notes'), ('other','table','notes');",
        )
        .await
        .unwrap();

        for sql in [
            "SELECT count(*) FROM thread_intent WHERE thread_id='child' AND updated_at IS NOT NULL",
            "SELECT count(*) FROM thread_intent WHERE thread_id='other' AND updated_at IS NULL",
            "SELECT count(*) FROM thread_journal WHERE thread_id='child' AND resolved_at IS NOT NULL",
            "SELECT count(*) FROM thread_journal WHERE thread_id='other' AND resolved_at IS NULL",
            "SELECT count(*) FROM thread_objects WHERE thread_id='child' AND name='NOTES'",
        ] {
            assert_eq!(query_i64(&db, sql).await.unwrap(), 1, "{sql}");
        }

        for (sql, message) in [
            ("DELETE FROM thread_intent WHERE thread_id='child'",
             "intent is one row: patch cairn:~/db/intent/1 instead"),
            ("INSERT INTO thread_headlines(thread_id,id,line,ref)
                VALUES ('child',12,'one too many','https://example.org')",
             "10 headlines are live: retire one with patch cairn:~/db/headlines/<id> {retire:true}"),
            ("UPDATE thread_headlines SET ref='cairn:~/db' WHERE thread_id='other'",
             "a headline ref is one canonical link"),
            ("UPDATE thread_headlines SET until='tomorrow' WHERE thread_id='other'",
             "a headline until is UTC to the second"),
            ("INSERT INTO thread_objects(thread_id,kind,name) VALUES ('child','view','notes')",
             "UNIQUE constraint failed"),
        ] {
            let error = db.execute_script(sql).await.unwrap_err();
            assert!(error.to_string().contains(message), "{sql}: {error}");
        }

        let allocate_index = "INSERT INTO thread_objects(thread_id,kind,name,of_table)
            SELECT thread_id,'index','note_order',n FROM thread_objects
            WHERE thread_id='child' AND kind='table'";
        db.execute_script(allocate_index).await.unwrap();
        let index_number = query_i64(&db, "SELECT n FROM thread_objects WHERE kind='index'")
            .await
            .unwrap();
        db.execute_script("DELETE FROM thread_objects WHERE kind='index'")
            .await
            .unwrap();
        db.execute_script(allocate_index).await.unwrap();
        let replacement = query_i64(
            &db,
            "SELECT attached.n FROM thread_objects attached
             JOIN thread_objects owner ON owner.n=attached.of_table
             WHERE owner.name='Notes' AND owner.thread_id='child' AND attached.kind='index'",
        )
        .await
        .unwrap();
        assert!(replacement > index_number);

        let error = db
            .execute_script("DELETE FROM threads WHERE id='child'")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("FOREIGN KEY"), "{error}");
        db.execute_script(
            "DELETE FROM thread_objects WHERE thread_id='child';
             DELETE FROM threads WHERE id='child';",
        )
        .await
        .unwrap();
        for table in tables {
            for (owner, expected) in [("child", 0), ("other", 1)] {
                let sql = format!("SELECT count(*) FROM {table} WHERE thread_id=?1");
                assert_eq!(
                    db.query_opt_i64(&sql, crate::turso::params![owner])
                        .await
                        .unwrap(),
                    Some(expected),
                    "{table}: {owner}",
                );
            }
        }
    }

    #[tokio::test]
    async fn pending_withdrawal_migration_deduplicates_deterministically() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("pending-migration.db"))
            .await
            .unwrap();
        db.execute_script(
            "CREATE TABLE executions(id TEXT PRIMARY KEY, issue_id TEXT, lifecycle TEXT, status TEXT, seq INTEGER);
             CREATE TABLE projects(id TEXT PRIMARY KEY, key TEXT);
             CREATE TABLE threads(id TEXT PRIMARY KEY, project_id TEXT, name TEXT, created_at INTEGER);
             CREATE TABLE recipe_resolutions(execution_id TEXT UNIQUE, project_id TEXT, created_by_kind TEXT, created_by TEXT, created_at INTEGER);
             CREATE TABLE execution_supersessions(id TEXT PRIMARY KEY, issue_id TEXT, superseded_execution_id TEXT, successor_execution_id TEXT, reason TEXT, actor_kind TEXT, actor_ref TEXT, created_at INTEGER);
             CREATE TABLE execution_gates(id TEXT PRIMARY KEY, execution_id TEXT);
             INSERT INTO projects VALUES('p', 'p');
             INSERT INTO threads VALUES('t', 'p', 'owner', 1), ('recreated', 'p', 'missing', 10);
             INSERT INTO executions VALUES
                ('canonical', 'i', 'canonical', 'running', 1),
                ('parallel', 'i', 'parallel', 'held', 99),
                ('a', 'i', 'pending', 'held', 2),
                ('b', 'i', 'pending', 'held', 3),
                ('c', 'i', 'pending', 'held', 3),
                ('d', 'j', 'pending', 'held', NULL),
                ('e', 'j', 'pending', 'held', 0),
                ('solo', 'k', 'pending', 'held', 1),
                ('project-a', NULL, 'pending', 'held', 1),
                ('project-b', NULL, 'pending', 'held', 2);
             INSERT INTO execution_gates VALUES('ga', 'a'), ('gb', 'b'), ('gc', 'c');
             INSERT INTO recipe_resolutions VALUES
                ('a', 'p', 'thread', 'cairn://p/p/owner', 2),
                ('b', 'p', 'agent', 'cairn://p/p/1/1/builder', 2),
                ('c', 'p', 'cli', NULL, 2),
                ('d', 'p', 'thread', 'cairn://p/p/missing', 2);"
        ).await.unwrap();
        db.execute_script(include_str!(
            "../../../../turso_migrations/0493_execution_pending_withdrawal.sql"
        ))
        .await
        .unwrap();
        let states = db
            .query_all(
                "SELECT id || ':' || lifecycle FROM executions ORDER BY rowid",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            states,
            [
                "canonical:canonical",
                "parallel:parallel",
                "a:superseded",
                "b:superseded",
                "c:pending",
                "d:superseded",
                "e:pending",
                "solo:pending",
                "project-a:pending",
                "project-b:pending"
            ]
        );
        let audits = db.query_all(
            "SELECT superseded_execution_id || ':' || successor_execution_id || ':' || reason || ':' || actor_kind || ':' || actor_ref FROM execution_supersessions ORDER BY superseded_execution_id",
            (), |row| row.text(0)).await.unwrap();
        assert_eq!(
            audits,
            [
                "a:c:successor_created:system:migration:execution_pending_withdrawal",
                "b:c:successor_created:system:migration:execution_pending_withdrawal",
                "d:e:successor_created:system:migration:execution_pending_withdrawal"
            ]
        );
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM execution_gates", (), |row| row.i64(0))
                .await
                .unwrap(),
            3
        );
        assert_eq!(db.query_one("SELECT filing_principal_kind || ':' || filing_principal_id FROM executions WHERE id='a'", (), |row| row.text(0)).await.unwrap(), "thread:t");
        assert_eq!(db.query_one("SELECT COUNT(*) FROM executions WHERE id IN ('b','c','d') AND filing_principal_kind IS NULL AND filing_principal_id IS NULL", (), |row| row.i64(0)).await.unwrap(), 3);
        assert!(db.execute_script("INSERT INTO executions(id,issue_id,lifecycle,status,seq) VALUES('duplicate','i','pending','held',4);").await.is_err());
    }

    /// The write requests the retired legacy import misfiled are deleted, and
    /// the consumers it moved onto them end. Every other request and consumer
    /// is untouched.
    #[tokio::test]
    async fn misfired_legacy_write_requests_are_deleted_and_their_consumers_cancelled() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("legacy-write-misfire.db"))
            .await
            .unwrap();
        db.execute_script(
            r#"CREATE TABLE check_requests(id TEXT PRIMARY KEY, consumer TEXT, requester_ref TEXT, context_json TEXT);
             CREATE TABLE check_lane_adoption_waiters(request_id TEXT, attempt_id TEXT, consumer TEXT, consumer_ref TEXT, state TEXT, evidence TEXT, updated_ms INTEGER);
             INSERT INTO check_requests VALUES
                ('misfired', 'write', 'retired-handle', '{"write_lane":{"phase":"legacy_fixer"}}'),
                ('verifier', 'write', 'live-job', '{"write_lane":{"phase":"verifier"}}'),
                ('requested', 'requested', 'live-job', NULL);
             INSERT INTO check_lane_adoption_waiters VALUES
                ('r', 'a', 'write', 'misfired', 'running', NULL, 5),
                ('r', 'a', 'write', 'retired-handle', 'cancelled', 'branch_retired', 4),
                ('s', 'b', 'write', 'verifier', 'running', NULL, 5);"#,
        )
        .await
        .unwrap();
        for script in [
            include_str!(
                "../../../../turso_migrations/0534_retire_misfired_legacy_write_waiters.sql"
            ),
            include_str!(
                "../../../../turso_migrations/0535_retire_misfired_legacy_write_requests.sql"
            ),
        ] {
            db.execute_script(script).await.unwrap();
        }
        assert_eq!(
            db.query_all("SELECT id FROM check_requests ORDER BY id", (), |row| row
                .text(0))
                .await
                .unwrap(),
            ["requested", "verifier"]
        );
        assert_eq!(
            db.query_all(
                "SELECT consumer_ref || ':' || state || ':' || COALESCE(evidence, '')
                   FROM check_lane_adoption_waiters ORDER BY consumer_ref",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
            [
                "misfired:cancelled:legacy import misfire: original write consumer retired-handle was already settled; re-filed request retired",
                "retired-handle:cancelled:branch_retired",
                "verifier:running:",
            ]
        );
    }

    #[tokio::test]
    async fn private_migrations_apply_in_order() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("private.turso.db"))
            .await
            .unwrap();
        let provenance = TURSO_MIGRATIONS
            .iter()
            .position(|m| m.name() == "check_config_revision")
            .unwrap();
        let mut applied = MigrationRunner::new(TURSO_MIGRATIONS[..provenance].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script("INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
            VALUES ('provenance','default','Provenance','PROV','/repo',1,1);
            INSERT INTO check_result_observations
              (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,
               complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail,defined_by_commit_sha)
            VALUES ('known','provenance','code','tree','known','known','env',0,'passed',1,1,1,1,1,1,'write','ok','config'),
                   ('unknown','provenance','code','tree','unknown','unknown','env',0,'passed',1,1,1,1,1,1,'write','ok',NULL),
                   ('empty','provenance','code','tree','empty','empty','env',0,'passed',1,1,1,1,1,1,'write','ok','');
            INSERT INTO check_result_cache (project_id,tree_hash,input_hash,check_name,exit_code,passed,output_tail,duration_ms,ran_at,defined_by_commit_sha)
                SELECT project_id,tree_hash,input_hash,check_name,exit_code,1,output_tail,duration_ms,ran_at,defined_by_commit_sha
                FROM check_result_observations WHERE project_id='provenance';
            INSERT INTO check_result_commit_aliases (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
                source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
                SELECT project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,id,tree_hash,input_hash,'fresh',1,defined_by_commit_sha
                FROM check_result_observations WHERE project_id='provenance';").await.unwrap();
        applied.extend(
            MigrationRunner::new(TURSO_MIGRATIONS[provenance..].to_vec())
                .run(&db)
                .await
                .unwrap(),
        );
        for table in ["check_result_observations", "check_result_cache"] {
            assert_eq!(db.query_text(format!("SELECT config_source || ':' || defined_by_commit_sha FROM {table} WHERE project_id='provenance' AND check_name='known'"), ()).await.unwrap().as_deref(), Some("in_tree:config"));
            assert_eq!(db.query_text(format!("SELECT CAST(COUNT(*) AS TEXT) FROM {table} WHERE project_id='provenance' AND check_name IN ('unknown','empty') AND config_source IS NULL AND defined_by_commit_sha IS NULL"), ()).await.unwrap().as_deref(), Some("2"));
            assert!(db.execute(format!("UPDATE {table} SET config_source='workspace', config_project_id='another-project', config_store_sha='store' WHERE project_id='provenance' AND check_name='known'"), ()).await.is_err());
        }
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_result_commit_aliases WHERE project_id='provenance' AND check_name IN ('unknown','empty') AND defined_by_commit_sha IS NULL").await.unwrap(), 2);
        assert!(db.execute("INSERT INTO check_result_workspace_aliases (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
            VALUES ('provenance','code','store','known','env',1,'known','tree','known','cached',2)", ()).await.is_err());
        for (source, commit, project, store) in [
            ("workspace", "'config'", "'provenance'", "'store'"),
            ("workspace", "NULL", "'other-project'", "'store'"),
            ("in_tree", "'config'", "NULL", "'store'"),
            ("unknown-source", "NULL", "NULL", "NULL"),
        ] {
            assert!(db.execute(format!("INSERT INTO check_result_observations
                (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,
                 complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail,
                 config_source,defined_by_commit_sha,config_project_id,config_store_sha)
                VALUES ('bad','provenance','code','tree','bad','bad','env',0,'passed',1,1,1,1,1,1,'write','ok',
                  '{source}',{commit},{project},{store})"), ()).await.is_err());
        }
        assert_lineage_pin(
            "private",
            &applied,
            &[
                "initial_schema",
                "search_outbox",
                "seed_default_workspace",
                "add_issue_dependencies",
                "change_preview_events",
                "uri_segments",
                "add_uri_segment_to_prompts",
                "add_job_id_to_prompts",
                "cohere_embeddings",
                "anon_device",
                "session_current_pos",
                "resource_surfacings",
                "memory_redux",
                "add_tool_use_id_to_prompts",
                "add_artifact_confirmed",
                "remove_ready_status",
                "messages_delivered_at",
                "pr_node_port_fires",
                "merge_request_owner",
                "add_uri_segment_to_action_runs",
                "vibe_axes",
                "add_segments_to_permission_requests",
                "add_labels",
                "add_parent_issue",
                "remove_managers",
                "child_side_channel_notices",
                "session_channel_cursor",
                "issue_parent_job",
                "queued_messages",
                "checkpoint_runs",
                "drop_dead_chats_table",
                "drop_workspaces_timezone_column",
                "annotations",
                "annotation_message_links",
                "annotation_uri_seq",
                "wake_subscriptions",
                "unify_side_channel_notices",
                "drop_annotation_tables",
                "memory_intake_ledger",
                "add_is_workspace_to_projects",
                "memory_triage_batches_and_drop_when_to_use",
                "memory_scope_node_id_and_status_lattice",
                "memory_triage_decision",
                "jobs_memory_review_state",
                "memory_canon_v2_consolidation",
                "memory_review_sent_state",
                "add_message_urgency",
                "add_event_thinking_tokens",
                "event_vibes_session_id",
                "session_skyline_cache_vibe_watermark",
                "clear_skyline_cache_for_content_bar_decomposition",
                "clear_skyline_cache_for_visual_height_sizing",
                "job_pack_anchor",
                "archival_storage",
                "archival_backfill_state",
                "archival_blobs",
                "event_read_tokens",
                "terminal_exit_wakes",
                "jobs_needs_fresh_session",
                "attention_items",
                "attention_escalate_at",
                "attention_fingerprint",
                "comment_seq",
                "clear_skyline_cache_for_system_event_filter",
                "merge_request_is_local",
                "config_disables",
                "tool_invocations",
                "job_browsers",
                "add_event_cost_usd",
                "attention_pushes",
                "attention_push_fingerprint",
                "merge_request_head_sha",
                "attention_read_cursors",
                "drop_attention_ledger",
                "drop_messages_delivered_at",
                "terminal_output_wakes",
                "event_content_change_id",
                "browser_last_active_at",
                "index_runs_session_id_created_at",
                "token_rollup",
                "drop_runs_backend",
                "team_routing",
                "cas_cache",
                "archival_pack_hash",
                // CAIRN-2270: the shared 0087 re-grain lives in the SHARED_TAIL,
                // which the macro emits BEFORE the private tail (0085/0086), so it
                // applies here between 0084 and 0085 despite its higher number.
                "token_rollup_hourly",
                "project_routes_local_path",
                "analytics_rollup_backfill_state",
                "reopen_analytics_backfill",
                "check_result_cache",
                "check_result_cache_input_hash",
                "drop_projects_server_id_and_servers",
                "tool_invocation_durations",
                "check_result_cache_job_id",
                "tool_invocation_result_backfill_state",
                "relink_merge_request_jobs",
                "jobs_child_base",
                "jobs_owns_ephemeral_worktree",
                "call_output_contract_and_run_tags",
                "workflow_progress",
                "check_result_cache_failure_kind",
                "executions_runner_device_id",
                "clear_invalid_job_worktree_paths",
                "workflow_journal",
                "workflow_restart_durability",
                "add_turn_end_reason",
                "index_hot_gui_status_queries",
                "normalize_openai_token_usage_components",
                "executor_enrollment",
                "check_result_cache_provenance",
                "executor_enrollment_expiry",
                "command_resource_profiles",
                "pack_catalog",
                "bind_agent_terminals_to_lifetime_leases",
                "add_jj_reconcile_intents",
                "add_agent_waits",
                "add_jj_reconcile_quarantines",
                "workflow_executor_anchor",
                "virtual_reconcile_coordinates",
                "virtual_workflow_coordinates",
                "integrity_sweep_state",
                "check_result_cache_recency_index",
                "session_account",
                "job_repls",
                "repl_exchanges",
                "rebind_terminals_to_residencies",
                "agent_waits_concurrent_calls",
                "image_refs",
                "write_replay_ledger",
                "mcp_continuation_prompts",
                "retire_snapshot_child_wakes",
                "unique_event_sequence",
                "check_result_cache_infra_suppression",
                "executor_enrollment_names",
                "check_result_observations",
                "check_definition_provenance",
                "conflict_resolution_sessions",
                "thread_compaction",
                "command_duration_profiles",
                "quarantine_saturation_memory_profiles",
                "channel_persistence",
                "channel_outbound_expired",
                "channel_thread_state",
                "channel_thread_suppression",
                "issue_kind",
                "pr_resolution_attribution",
                "add_check_observation_public_handle",
                "repair_check_observation_public_handle",
                "verdict_reuse_facts",
                "command_contention_profiles",
                "rebase_replay_status",
                "response_invocations",
                "route_firings",
                "channel_outbound_route_kind",
                "route_firing_content",
                "threads_entity",
                "migrate_issue_threads",
                "executor_desktop_automation",
                "thread_title_retires",
                "thread_compaction_seed_bytes",
                "thread_compaction_capacity_trigger",
                "clear_skyline_cache_for_compact_bars",
                "turn_embeddings",
                "turns_created_at_index",
                "turn_embedding_state",
                "check_result_cache_ran_at_millis",
                "authority_grants",
                "inherit_thread_id_for_child_jobs",
                "turn_end_check_attempts",
                "route_fact_samples",
                "build_change_ride_alongs",
                "check_result_cache_row_family",
                "disclosure_remediation",
                "lowercase_project_keys",
                "lowercase_project_routes",
                "canonicalize_uri_identity_columns",
                "channel_inbound_rejection_reason",
                "tool_analytics_hourly",
                "github_relay_delivery_health",
                "github_relay_pending_key",
                "discord_surface",
                "channel_conversation_binding",
                "channel_ask_resolution",
                "authority_attribution",
                "ask_resolution_provenance",
                "repair_attention_pushes_index_parity",
                "repair_prompts_column_order_parity",
                "issue_authorship",
                "codex_watchdog_ledger",
                "github_relay_key_rotation_time",
                "canonicalize_channel_permission_answers",
                "canonical_project_keys",
                "canonical_discord_surface_project_keys",
                "canonical_project_routes",
                "posts",
                "index_liveness_joins",
                "attention_push_retirement",
                "attention_push_retirement_backfill",
                "index_thread_status_rollup",
                "project_thread_number",
                "thread_read_positions",
                "job_file_activity",
                "job_presence",
                "codemap_cache",
                "runtime_admission",
                "prepared_runtime_calls",
                "wake_schedules",
                "index_thread_unread_scan",
                "thread_eras",
                "channel_ask_action_park",
                "check_result_cache_job_check_recency_index",
                "channel_outbound_retry",
                "project_home_indexes",
                "github_relay_unmapped_mentions",
                "wake_conditions",
                "repair_codex_watchdog_lifecycle_kind",
                "channel_state_card",
                "thread_automations",
                "kind_scoped_device_enrollment",
                "human_base_merge_policy",
                "merge_attempt_journal",
                "thread_branches",
                "write_replay_ownership",
                "retire_needs_fresh_session",
                "close_replaced_sessions",
                "home_prose_index",
                "executor_repairs",
                "attachments",
                "contended_identifier_obligations",
                "event_vibe_revision",
                "execution_canonical_lineage",
                "state_card_pin_attempts",
                "issue_resolution_generation",
                "attention_push_key_lookup",
                "executor_enrollment_supersession",
                "execution_queue",
                "response_invocation_account",
                "execution_queue_project_provisioning",
                "channel_agent_messages",
                "condition_evaluation_outcome",
                "prepared_ordinary_launches",
                "team_ordinary_admission_authority",
                "purge_poisoned_duration_profiles",
                "fact_log",
                "drop_route_fact_samples",
                "channel_outbound_last_attempt",
                "executor_preparation_refusals",
                "fact_log_wakes",
                "post_feed_watch_as_fact_clause",
                "account_credential_events",
                "permission_resume_error",
                "thread_compaction_unconfirmed_start_trigger",
                "terminal_exit_reason",
                "ref_store_maintenance",
                "prompt_withdrawal",
                "provider_limit_holds",
                "execution_after_gates",
                "retire_issue_dependencies",
                "reconcile_resolution_basis",
                "held_publications",
                "provider_limit_failover",
                "tenets",
                "tenet_ruling_imports",
                "tenet_evidence",
                "tenet_evidence_measured_by",
                "command_outcome_history",
                "pr_publish_attempts",
                "index_sibling_job_lookup",
                "inference_records",
                "object_store_maintenance",
                "ingress_events",
                "tenet_statements",
                "check_observation_platform_relabels",
                "subscription_periods",
                "runner_events",
                "job_artifact_inputs",
                "check_deferred_tests",
                "prepared_ordinary_launch_origin",
                "index_execution_gates_execution",
                "drop_check_test_outcomes_view",
                "execution_queue_build_volume_absent",
                "job_goal_intent",
                "purpose_debts",
                "compile_facts",
                "turn_end_check_attempt_plan",
                "embedding_space",
                "tenet_rationale",
                "command_resource_memory_kills",
                "run_activity_minutes",
            ],
        );
    }

    /// CAIRN-3293: the retirement removes every seeded child-attention default
    /// that would keep a job in the watcher set — `active` and `muted` alike,
    /// since a `muted` one still draws passive pushes for children the job may no
    /// longer own. Rows that only ever suppress (`unsubscribed`), rows a node
    /// created deliberately, and the non-derivable `user`/`peer`/`process` sources
    /// all survive.
    #[tokio::test]
    async fn snapshot_child_wakes_are_retired_without_touching_deliberate_rows() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-child-wakes.turso.db"))
            .await
            .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0130")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        const DEFAULT_KINDS: &str = r#"["message","permission","question","resolved","review"]"#;
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
             VALUES ('stale', 'project', 'complete', 1, 1), ('live', 'project', 'running', 2, 2);
             INSERT INTO wake_subscriptions
               (id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
             VALUES
               ('seeded', 'stale', 'issue', 'cairn://p/PRJ/2', '{DEFAULT_KINDS}', 'active', 'system', 1, 1, 0),
               ('muted-seed', 'stale', 'issue', 'cairn://p/PRJ/3', '{DEFAULT_KINDS}', 'muted', 'system', 1, 1, 0),
               ('refused-seed', 'stale', 'issue', 'cairn://p/PRJ/5', '{DEFAULT_KINDS}', 'unsubscribed', 'system', 1, 1, 0),
               ('agent-muted', 'live', 'issue', 'cairn://p/PRJ/6', NULL, 'muted', 'agent', 1, 1, 0),
               ('agent-watch', 'live', 'issue', 'cairn://p/PRJ/4', NULL, 'active', 'agent', 1, 1, 0),
               ('job-default', 'live', 'user', NULL, NULL, 'active', 'system', 1, 1, 0),
               ('terminal', 'live', 'process', 'cairn://p/PRJ/4/1/builder/terminal/dev', '[\"terminal_exit\"]', 'active', 'system', 1, 1, 1);"
        ))
        .await
        .unwrap();

        let retirement = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version == "0130")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(
            MigrationRunner::new(retirement).run(&db).await.unwrap(),
            vec!["0130_retire_snapshot_child_wakes".to_string()]
        );

        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM wake_subscriptions WHERE id IN ('seeded', 'muted-seed')"
            )
            .await
            .unwrap(),
            0,
            "every snapshot default that would keep the job watching is gone, \
             muted included"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM wake_subscriptions
                 WHERE id IN ('refused-seed', 'agent-muted', 'agent-watch', 'job-default', 'terminal')"
            )
            .await
            .unwrap(),
            5,
            "suppressing refusals, deliberate rows, and non-derivable sources survive"
        );
    }

    #[tokio::test]
    async fn invalid_job_worktree_paths_are_cleared() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("invalid-worktree-paths.turso.db"))
                .await
                .unwrap();
        let before_0104 = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0104")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before_0104).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (id, project_id, status, worktree_path, branch, created_at, updated_at)
             VALUES ('root', 'project', 'complete', '/', 'agent/root', 1, 1),
                    ('empty', 'project', 'complete', '  ', 'agent/empty', 1, 1),
                    ('valid', 'project', 'complete', '/managed/worktree', 'agent/valid', 1, 1);",
        )
        .await
        .unwrap();

        let cleanup = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version == "0104")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(
            MigrationRunner::new(cleanup).run(&db).await.unwrap(),
            vec!["0104_clear_invalid_job_worktree_paths".to_string()]
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE id IN ('root', 'empty') AND worktree_path IS NULL AND branch IS NULL"
            )
            .await
            .unwrap(),
            2
        );
        assert_eq!(
            db.query_text("SELECT worktree_path FROM jobs WHERE id = 'valid'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("/managed/worktree")
        );
    }

    #[tokio::test]
    async fn virtual_coordinates_preserve_job_and_reconcile_state() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("virtual-coordinates.turso.db"))
            .await
            .unwrap();
        let before_0118 = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0118")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before_0118).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (
                 id, project_id, status, worktree_path, owns_ephemeral_worktree,
                 branch, base_branch, base_commit, created_at, updated_at
             ) VALUES (
                 'job', 'project', 'running', '/legacy/job', 1,
                 'agent/job', 'main', 'base-sha', 1, 1
             );
             INSERT INTO jj_reconcile_intents (
                 id, project_id, store_path, target_branch, destination_commit,
                 created_at, updated_at
             ) VALUES ('intent', 'project', '/store', 'main', 'destination-sha', 1, 1);
             INSERT INTO jj_reconcile_items (
                 intent_id, bookmark, workspace_path, observed_tip, workspace_lineage,
                 status, updated_at
             ) VALUES ('intent', 'agent/job', '/legacy/job', 'observed-sha', 'lineage', 'pending', 1);",
        )
        .await
        .unwrap();

        let migration = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version == "0118")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(
            MigrationRunner::new(migration).run(&db).await.unwrap(),
            vec!["0118_virtual_reconcile_coordinates".to_string()]
        );
        assert_eq!(
            db.query_text(
                "SELECT branch || '|' || base_branch || '|' || base_commit FROM jobs WHERE id = 'job'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("agent/job|main|base-sha")
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('jobs') WHERE name IN ('worktree_path', 'owns_ephemeral_worktree')",
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            db.query_text(
                "SELECT bookmark || '|' || observed_tip || '|' || status FROM jj_reconcile_items WHERE intent_id = 'intent'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("agent/job|observed-sha|pending")
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('jj_reconcile_items') WHERE name IN ('workspace_path', 'workspace_lineage')",
            )
            .await
            .unwrap(),
            0
        );
    }

    async fn explain_plan(db: &LocalDb, sql: &str) -> Vec<String> {
        db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), (), |row| row.text(3))
            .await
            .unwrap()
    }

    /// The vibe writer derives each new revision from the newest existing one,
    /// and the embed worker persists a batch one row at a time — so this
    /// subquery runs once per vibe. If it walks the table, a batch of M vibes
    /// against N accumulated ones costs O(M*N), which would trade a read-side
    /// win for a write-side regression (CAIRN-4710 review).
    ///
    /// The form is `ORDER BY revision DESC LIMIT 1` rather than
    /// `MAX(revision)` because that is what this engine answers by seeking the
    /// index edge; `MAX(indexed_col)` walks the index instead. Both return the
    /// same number, so only a plan assertion can witness the difference.
    #[tokio::test]
    async fn event_vibe_revision_is_assigned_from_the_index_edge() {
        const NEWEST_REVISION: &str =
            "SELECT revision FROM event_vibes ORDER BY revision DESC LIMIT 1";

        let db = migrated_db().await.unwrap();
        let plan = explain_plan(&db, NEWEST_REVISION).await;

        assert!(
            plan.iter()
                .any(|step| step.contains("idx_event_vibes_revision")),
            "the revision edge must be reached through its index, got {plan:?}"
        );
        // Deliberately NOT asserting the absence of "SCAN": this engine labels
        // an ordered covering-index read SCAN even though `LIMIT 1` stops it at
        // the first entry. No test measures that the cost is constant; what
        // this test pins is that the index supplies the order, which is what
        // lets the limit stop early at all.
        assert!(
            !plan.iter().any(|step| crate::storage::plan_has_sort(step)),
            "the index order must satisfy ORDER BY without a sort, got {plan:?}"
        );
    }

    async fn query_i64(db: &LocalDb, sql: &'static str) -> DbResult<i64> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(sql, ()).await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("missing integer row".to_string()))?;
                row.i64(0)
            })
        })
        .await
    }

    async fn query_text(db: &LocalDb, sql: &'static str) -> DbResult<String> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(sql, ()).await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("missing text row".to_string()))?;
                row.text(0)
            })
        })
        .await
    }

    #[tokio::test]
    async fn uri_segment_backfill_handles_natural_suffix_collisions() {
        let temp = tempdir().unwrap();
        let path = temp.keep().join("cairn-uri-collision.db");
        let db = LocalDb::open_unsynced_for_test(path).await.unwrap();
        MigrationRunner::new(TURSO_MIGRATIONS[..5].to_vec())
            .run(&db)
            .await
            .unwrap();

        db.execute_script(
            "
            INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at)
             VALUES ('default', 'Default', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'PROJ', '/tmp/project', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Issue', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe-1', 'issue-1', 'project-1', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('parent-1', 'exec-1', 'parent', 'issue-1', 'project-1', 'Parent', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('unsafe-parent', 'exec-1', 'unsafe', 'issue-1', 'project-1', 'Build / Test?#', 'running', 2, 2);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-1', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore', 'running', 0, 3, 3);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-2', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore', 'running', 1, 4, 4);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-3', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore 2', 'running', 2, 5, 5);
            INSERT INTO chats(id, project_id, status, created_at, updated_at)
             VALUES ('chat-1', 'project-1', 'running', 6, 6);
            INSERT INTO chats(id, project_id, status, created_at, updated_at)
             VALUES ('chat-2', 'project-1', 'running', 7, 7);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![TURSO_MIGRATIONS[5]])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'parent-1'")
                .await
                .unwrap(),
            "parent"
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT uri_segment FROM jobs WHERE id = 'unsafe-parent'"
            )
            .await
            .unwrap(),
            "build-test"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE uri_segment GLOB '*[^a-z0-9-]*'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(DISTINCT uri_segment) FROM jobs WHERE parent_job_id = 'parent-1'"
            )
            .await
            .unwrap(),
            3
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-1'")
                .await
                .unwrap(),
            "explore"
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-2'")
                .await
                .unwrap(),
            "explore-task-2"
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-3'")
                .await
                .unwrap(),
            "explore-2"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'parent-1' AND uri_segment IS NOT NULL"
            )
            .await
            .unwrap(),
            3
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM chats WHERE id = 'chat-1'")
                .await
                .unwrap(),
            "chat"
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM chats WHERE id = 'chat-2'")
                .await
                .unwrap(),
            "chat-chat-2"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(DISTINCT uri_segment) FROM chats WHERE project_id = 'project-1'"
            )
            .await
            .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn migration_0042_backfills_memory_spine_columns() {
        let temp = tempdir().unwrap();
        let path = temp.keep().join("cairn-memory-0042.db");
        let db = LocalDb::open_unsynced_for_test(path).await.unwrap();

        let pre = MigrationRunner::new(TURSO_MIGRATIONS[..41].to_vec())
            .run(&db)
            .await
            .unwrap();
        assert_eq!(pre.len(), 41);

        db.execute_script(
            "
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
             VALUES ('workspace', 'default', 'Workspace', 'WKS', '/tmp/workspace', 1, 1, 1);
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'PRJ', '/tmp/project', 1, 1);
            INSERT INTO memories(id, project_id, content, confidence, status, provenance_uri, created_at, updated_at, surfaced_count, active)
             VALUES ('workspace-memory', NULL, 'workspace content', 'tentative', 'handled', NULL, 1, 1, 0, 1);
            INSERT INTO memories(id, project_id, content, confidence, status, provenance_uri, created_at, updated_at, surfaced_count, active)
             VALUES ('project-memory', 'project-1', 'project content', 'tentative', 'pending', NULL, 2, 2, 0, 1);
            INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Memory triage', 'active', 1, 1);
            INSERT INTO memory_triage_issue_memories(issue_id, memory_id)
             VALUES ('issue-1', 'project-memory');
            ",
        )
        .await
        .unwrap();

        let applied = MigrationRunner::new(vec![TURSO_MIGRATIONS[41]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied,
            vec!["0042_memory_scope_node_id_and_status_lattice".to_string()]
        );

        assert_eq!(
            query_text(
                &db,
                "SELECT status FROM memories WHERE id = 'workspace-memory'"
            )
            .await
            .unwrap(),
            "claimed"
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT project_id || ':' || scope || ':' || scope_value FROM memories WHERE id = 'workspace-memory'"
            )
            .await
            .unwrap(),
            "workspace:workspace:workspace"
        );
        let applied_0043 = MigrationRunner::new(vec![TURSO_MIGRATIONS[42]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied_0043,
            vec!["0043_memory_triage_decision".to_string()]
        );

        assert_eq!(
            query_text(
                &db,
                "SELECT scope || ':' || scope_value FROM memories WHERE id = 'project-memory'"
            )
            .await
            .unwrap(),
            "project:project-1"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM memories WHERE status = 'handled'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM memories WHERE job_id IS NULL AND node_seq IS NULL AND promoted_commit_sha IS NULL AND reason IS NULL"
            )
            .await
            .unwrap(),
            2
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('scope', 'scope_value', 'job_id', 'node_seq', 'promoted_commit_sha', 'reason')"
            )
            .await
            .unwrap(),
            6
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT dflt_value FROM pragma_table_info('memories') WHERE name = 'status'"
            )
            .await
            .unwrap(),
            "'draft'"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_memories_job_node_seq'"
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM memory_triage_issue_memories WHERE issue_id = 'issue-1' AND memory_id = 'project-memory'"
            )
            .await
            .unwrap(),
            1
        );

        let applied_0044 = MigrationRunner::new(vec![TURSO_MIGRATIONS[43]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied_0044,
            vec!["0044_jobs_memory_review_state".to_string()]
        );
        let applied_0045 = MigrationRunner::new(vec![TURSO_MIGRATIONS[44]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied_0045,
            vec!["0045_memory_canon_v2_consolidation".to_string()]
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM memories")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM memory_triage_issue_memories")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('confidence', 'active', 'surfaced_count', 'last_surfaced_at')"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name = 'name'"
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('job_id', 'node_seq') AND \"notnull\" = 1"
            )
            .await
            .unwrap(),
            2
        );
    }

    /// Apply migrations through 0024 (manager schema present), seed a manager
    /// plus a row referencing it in every manager column, then apply the
    /// FK-off migration 0025. Proves the runner's foreign-keys-off path handles
    /// real referencing data without violation, drops the manager surface
    /// physically, preserves every non-manager row, and leaves no foreign key
    /// pointing at a manager table.
    #[tokio::test]
    async fn migration_0025_removes_managers_with_referencing_data() {
        let temp = tempdir().unwrap();
        let path = temp.keep().join("cairn-remove-managers.db");
        let db = LocalDb::open_unsynced_for_test(path).await.unwrap();

        // Everything before 0025 (manager tables + manager_id columns present).
        let pre = MigrationRunner::new(TURSO_MIGRATIONS[..24].to_vec())
            .run(&db)
            .await
            .unwrap();
        assert_eq!(pre.len(), 24);

        // Seed a manager and a referencing row in each manager column.
        db.execute_script(
            "
            INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO managers(id,project_id,name,branch,created_at,updated_at) VALUES('m','p','M','b',1,1);
            INSERT INTO issues(id,project_id,number,title,description,manager_id,created_at,updated_at) VALUES('i','p',1,'Issue title','Index me','m',1,1);
            INSERT INTO jobs(id,project_id,node_name,status,manager_id,created_at,updated_at) VALUES('j','p','N','running','m',1,1);
            INSERT INTO turns(id,session_id,sequence,manager_id,created_at,updated_at) VALUES('t','sess',1,'m',1,1);
            INSERT INTO messages(id,channel_type,channel_id,sender_name,content,recipient_manager_id,created_at) VALUES('msg','direct','i','system','hello','m',1);
            INSERT INTO merge_requests(id,job_id,project_id,issue_id,manager_id,title,source_branch,target_branch,opened_at,updated_at) VALUES('mr','j','p','i','m','PR','src','dst',1,1);
            ",
        )
        .await
        .unwrap();

        // Apply 0025 alone (the FK-off rebuild migration).
        let applied = MigrationRunner::new(vec![TURSO_MIGRATIONS[24]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(applied, vec!["0025_remove_managers".to_string()]);

        // Manager tables are physically gone.
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name LIKE '%manager%'"
            )
            .await
            .unwrap(),
            0
        );
        // No scratch rebuild tables left behind.
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE '%_new' OR name LIKE '%_old'"
            )
            .await
            .unwrap(),
            0
        );
        // Every referencing row survived the rebuild.
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM issues WHERE id = 'i'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM jobs WHERE id = 'j'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM turns WHERE id = 't'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM messages WHERE id = 'msg'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM merge_requests WHERE id = 'mr'")
                .await
                .unwrap(),
            1
        );

        // No foreign key anywhere still targets a manager table, and the rebuilt
        // tables keep their non-manager foreign keys (e.g. jobs -> projects).
        let (manager_fks, jobs_to_projects) = db
            .read(|conn| {
                Box::pin(async move {
                    let mut tables = Vec::new();
                    let mut rows = conn
                        .query("SELECT name FROM sqlite_master WHERE type = 'table'", ())
                        .await?;
                    while let Some(row) = rows.next().await? {
                        tables.push(row.text(0)?);
                    }
                    drop(rows);

                    let mut manager_fks = 0i64;
                    let mut jobs_to_projects = 0i64;
                    for table in &tables {
                        let q = format!("PRAGMA foreign_key_list('{table}')");
                        let mut rows = conn.query(&q, ()).await?;
                        while let Some(row) = rows.next().await? {
                            // columns: id, seq, table, from, to, ...
                            let target = row.text(2)?;
                            if target.starts_with("manager") {
                                manager_fks += 1;
                            }
                            if table == "jobs" && target == "projects" {
                                jobs_to_projects += 1;
                            }
                        }
                    }
                    Ok((manager_fks, jobs_to_projects))
                })
            })
            .await
            .unwrap();
        assert_eq!(
            manager_fks, 0,
            "no FK should still point at a manager table"
        );
        assert!(
            jobs_to_projects >= 1,
            "jobs must retain its non-manager FK to projects"
        );

        // Search triggers survived the rebuild: inserting a fresh issue enqueues
        // a search_outbox row.
        let before = query_i64(&db, "SELECT COUNT(*) FROM search_outbox")
            .await
            .unwrap();
        db.execute(
            "INSERT INTO issues(id,project_id,number,title,description,created_at,updated_at) VALUES('i2','p',2,'Another','Index me too',2,2)",
            (),
        )
        .await
        .unwrap();
        let after = query_i64(&db, "SELECT COUNT(*) FROM search_outbox")
            .await
            .unwrap();
        assert_eq!(after, before + 1, "issues search trigger must still fire");
    }

    #[tokio::test]
    async fn migrates_issue_backed_threads_to_first_class_ownership() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-cutover.turso.db"))
            .await
            .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0157")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','CAIRN','/tmp/cairn',1,1);
            INSERT INTO issues(id,project_id,number,title,status,kind,created_at,updated_at)
              VALUES('thread','p',3404,'General','active','thread',2,3);
            INSERT INTO issues(id,project_id,number,title,status,kind,created_at,updated_at)
              VALUES('fake','p',3443,'Settings','closed','issue',2,3);
            INSERT INTO issues(id,project_id,number,title,parent_issue_id,kind,created_at,updated_at)
              VALUES('child','p',4000,'Child','thread','issue',2,3);
            INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
              VALUES('exec','build','thread','p','running',4,1);
            INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at)
              VALUES('job','exec','thread','p','builder','running',4,4);
            INSERT INTO runs(id,issue_id,project_id,job_id,status,created_at,updated_at)
              VALUES('run','thread','p','job','running',4,4);
            INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at)
              VALUES('message','issue','CAIRN/3404','user','hello',5);
            INSERT INTO comments(id,issue_id,content,source,created_at)
              VALUES('comment','thread','note','user',5);
            INSERT INTO labels(id,workspace_id,name,color,created_at,updated_at)
              VALUES('label','default','thread','#000000',5,5);
            INSERT INTO issue_labels(issue_id,label_id,created_at) VALUES('thread','label',5);
            INSERT INTO issue_workspaces(issue_id,execution_id,surface,layout_json,schema_version,updated_at,revision)
              VALUES('thread','exec','desktop','{}',1,5,1);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared_tail_migrate_issue_threads!()])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(&db, "SELECT name FROM threads WHERE id='thread'")
                .await
                .unwrap(),
            "general"
        );
        assert_eq!(
            query_text(&db, "SELECT status FROM threads WHERE id='fake'")
                .await
                .unwrap(),
            "closed"
        );
        assert_eq!(
            query_text(&db, "SELECT thread_id FROM jobs WHERE id='job'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_text(&db, "SELECT channel_id FROM messages WHERE id='message'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM jobs WHERE id='job' AND issue_id IS NULL AND execution_id IS NULL").await.unwrap(), 1);
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM runs WHERE id='run' AND issue_id IS NULL"
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            query_text(&db, "SELECT channel_type FROM messages WHERE id='message'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_text(&db, "SELECT thread_id FROM comments WHERE id='comment'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_text(&db, "SELECT parent_thread_id FROM issues WHERE id='child'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM executions WHERE id='exec'")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM issues WHERE id IN ('thread','fake')"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM issue_labels WHERE issue_id='thread'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('issues') WHERE name='kind'"
            )
            .await
            .unwrap(),
            0
        );
    }

    /// The backfill is what makes an already-spawned thread task openable: the
    /// thread pane can only see jobs whose `thread_id` matches, so a child that
    /// was never stamped stays orphaned forever without it. A grandchild proves
    /// the walk is recursive rather than one generation deep, and the issue job
    /// proves ownership is inherited, not invented — a child of a job that
    /// belongs to no thread must keep belonging to no thread.
    #[tokio::test]
    async fn backfills_thread_ownership_onto_children_of_thread_jobs() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("thread-child-backfill.turso.db"))
                .await
                .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0167")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','CAIRN','/tmp/cairn',1,1);
            INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
              VALUES('t','p','general','active','none',1,1);
            INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('session','t','p','idle','thread','Thread',1,1);
            INSERT INTO jobs(id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('task','session','p','complete','survey','Survey',2,2);
            INSERT INTO jobs(id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('subtask','task','p','complete','probe','Probe',3,3);
            INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
              VALUES('i','p',1,'Work','active',1,1);
            INSERT INTO jobs(id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('builder','i','p','running','builder','Builder',1,1);
            INSERT INTO jobs(id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('issue-task','builder','i','p','complete','explore','Explore',2,2);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared_tail_inherit_thread_id_for_child_jobs!()])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(&db, "SELECT thread_id FROM jobs WHERE id='task'")
                .await
                .unwrap(),
            "t",
            "a task spawned by a thread's session belongs to that thread"
        );
        assert_eq!(
            query_text(&db, "SELECT thread_id FROM jobs WHERE id='subtask'")
                .await
                .unwrap(),
            "t",
            "ownership carries down every generation, not just the first"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE thread_id IS NOT NULL AND id IN ('builder','issue-task')"
            )
            .await
            .unwrap(),
            0,
            "an issue execution's jobs belong to no thread"
        );
    }

    /// Rotation wrote only `replaced_by_id` to the session it replaced, so live
    /// installs carry predecessors that still read `open` with no terminal
    /// reason — two of the five sessions under CAIRN-4602's builder, whose rows
    /// this seeds verbatim. Closing a replaced row is safe by construction and
    /// closing anything else is not, so the backfill's edge is exactly
    /// `replaced_by_id IS NOT NULL`.
    #[tokio::test]
    async fn backfill_closes_only_the_sessions_something_replaced() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("close-replaced-sessions.turso.db"))
                .await
                .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0224")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','cairn','/tmp/cairn',1,1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
              VALUES('j','p','failed',1,1);
            -- `replaced_by_id` and `jobs.current_session_id` are enforced
            -- references, so the lineage seeds newest-first and the job adopts
            -- its head afterwards.
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES('s5','j','codex','open',5,41,41);
            INSERT INTO sessions(id, job_id, backend, status, replaced_by_id,
                                 sequence, created_at, updated_at)
              VALUES('s4','j','codex','open','s5',4,31,40);
            INSERT INTO sessions(id, job_id, backend, status, terminal_reason, replaced_by_id,
                                 sequence, created_at, closed_at, updated_at)
              VALUES('s3','j','codex','closed','provider_silence_already_terminal_reconciled',
                     's4',3,1,30,30);
            UPDATE jobs SET current_session_id='s5' WHERE id='j';
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared_tail_close_replaced_sessions!()])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(
                &db,
                "SELECT status || ' ' || terminal_reason FROM sessions WHERE id='s4'"
            )
            .await
            .unwrap(),
            "closed rotated",
            "a session something replaced can never take another turn"
        );
        assert_eq!(
            query_i64(&db, "SELECT closed_at FROM sessions WHERE id='s4'")
                .await
                .unwrap(),
            40,
            "a backfilled close dates from the replacement, not from the migration"
        );
        assert_eq!(
            query_text(&db, "SELECT terminal_reason FROM sessions WHERE id='s3'")
                .await
                .unwrap(),
            "provider_silence_already_terminal_reconciled",
            "a row that already recorded why it died keeps that reason"
        );
        assert_eq!(
            query_text(&db, "SELECT status FROM sessions WHERE id='s5'")
                .await
                .unwrap(),
            "open",
            "the job's current session is not replaced, so the backfill leaves it alone — \
             a terminal job is not evidence its conversation is unusable"
        );
    }

    /// Settled and still-pending ledger rows survive the digest column, which
    /// leaves them NULL rather than inventing a digest for an input it never saw.
    #[tokio::test]
    async fn write_replay_input_digest_keeps_existing_rows_without_a_digest() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("replay-digest.turso.db"))
            .await
            .unwrap();
        let name = "write_replay_input_digest";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .unwrap();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES('r','running',1,1);
             INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at)
               VALUES('r','settled','{\"applied\":[]}',1),
                     ('r','pending','__cairn_write_resource_pending__',2);
             INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at,
                                             owner_token, finalized, claimed_at)
               VALUES('r','owned','{\"applied\":[]}',3,'owner',0,3);",
        )
        .await
        .unwrap();
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        let rows = db
            .query_all(
                "SELECT tool_use_id, report, finalized, owner_token, input_digest
                 FROM write_replay_ledger ORDER BY created_at",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.i64(2)?,
                        row.opt_text(3)?,
                        row.opt_text(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("settled".into(), "{\"applied\":[]}".into(), 1, None, None),
                (
                    "pending".into(),
                    "__cairn_write_resource_pending__".into(),
                    1,
                    None,
                    None
                ),
                (
                    "owned".into(),
                    "{\"applied\":[]}".into(),
                    0,
                    Some("owner".into()),
                    None
                ),
            ]
        );
    }

    #[tokio::test]
    async fn queued_answer_authorship_backfills_only_prompt_rows() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("queued-answer-authorship.turso.db"))
                .await
                .unwrap();
        let name = "queued_answer_authorship";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .unwrap();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j','p','running',1,1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
               VALUES('r','j','p','live',1,1);
             INSERT INTO prompts(id,run_id,job_id,questions,response,created_at,answered_at,
                                 resolution_id,resolution_surface,resolution_actor)
               VALUES('answer','r','j','[]','stored answer',1,2,
                      'resolution','resource_patch','cairn://p/p/execution'),
                     ('unknown','r','j','[]','legacy answer',1,2,NULL,NULL,NULL);
             INSERT INTO queued_messages(id,job_id,content,delivery,created_at,delivered_at)
               VALUES('operator','j','typed words','queue',1,NULL),
                     ('answer','j','answer text','steer',2,NULL),
                     ('unknown','j','old answer text','steer',2,3);",
        )
        .await
        .unwrap();
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        let rows = db
            .query_all(
                "SELECT id, kind, resolution, delivered_at FROM queued_messages ORDER BY id",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.opt_text(2)?,
                        row.opt_i64(3)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(rows[1].0, "operator");
        assert_eq!(rows[1].1, "operator");
        assert!(rows[1].2.is_none());
        assert_eq!(rows[0].1, "question_answer");
        let receipt: crate::models::ResolutionReceipt =
            serde_json::from_str(rows[0].2.as_ref().unwrap()).unwrap();
        assert_eq!(receipt.id.as_deref(), Some("resolution"));
        assert_eq!(receipt.surface, "resource_patch");
        assert_eq!(receipt.actor.as_deref(), Some("cairn://p/p/execution"));
        assert_eq!(receipt.resolved_at, 2000);
        assert_eq!(rows[2].1, "question_answer");
        let legacy: crate::models::ResolutionReceipt =
            serde_json::from_str(rows[2].2.as_ref().unwrap()).unwrap();
        assert_eq!(legacy.surface, "legacy_unknown");
        assert!(
            legacy.actor.is_none(),
            "unknown authorship must stay unknown"
        );
        assert_eq!(rows[2].3, Some(3), "delivery stamps survive the migration");
    }

    /// cairn/5537: each addressed direct's recipient moves off `messages` into
    /// `message_recipients`, keyed by the run's job; a direct whose run is gone
    /// keeps its run id with no job, and one that named no run gets no row. The
    /// column goes, and the table keeps its search triggers and other indexes.
    #[tokio::test]
    async fn message_recipients_backfill_moves_each_direct_s_recipient_off_messages() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("message-recipients.turso.db"))
            .await
            .unwrap();
        let name = "message_recipients";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let migration = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("the migration is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','P','p','/tmp/p',1,1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
              VALUES('j','p','running',1,1);
            INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
              VALUES('r','j','p','live',1,1);
            INSERT INTO messages(id, channel_type, sender_name, recipient_run_id, content, created_at)
              VALUES('live','direct','a','r','to a live run',10),
                    ('orphan','direct','a','gone','to a deleted run',11),
                    ('unaddressed','direct','a',NULL,'to nobody',12),
                    ('channel','issue','a',NULL,'not a direct',13);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(
                &db,
                "SELECT group_concat(message_id || ':' || position || ':' || COALESCE(recipient_job_id, '-')
                        || ':' || COALESCE(recipient_run_id, '-') || ':' || created_at
                        || ':' || COALESCE(wake, '-'), ' ')
                   FROM (SELECT * FROM message_recipients ORDER BY message_id)"
            )
            .await
            .unwrap(),
            "live:0:j:r:10:- orphan:0:-:gone:11:-",
            "a live run maps to its job, a gone run keeps its id, and no other row is written"
        );
        // The primary key is what makes the backfill safe to run again.
        db.execute(
            "INSERT OR IGNORE INTO message_recipients
               (message_id, position, recipient_job_id, recipient_run_id, created_at)
             VALUES('live', 0, 'j', 'r', 10)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM message_recipients")
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master
                  WHERE type = 'table' AND name = 'messages' AND sql LIKE '%recipient_run_id%'"
            )
            .await
            .unwrap(),
            0,
            "the column is gone"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'messages'"
            )
            .await
            .unwrap(),
            3,
            "the search triggers survive"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name IN
                   ('idx_messages_channel', 'idx_messages_created_at', 'idx_messages_channel_created',
                    'idx_messages_channel_seq', 'idx_messages_sender', 'idx_message_recipients_job')"
            )
            .await
            .unwrap(),
            6
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'idx_messages_recipient'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM messages")
                .await
                .unwrap(),
            4,
            "every message survives"
        );
    }

    /// cairn/7650: existing rows are numbered in creation order within their
    /// scope, a row inserted afterwards takes the next number in its own
    /// insert, a deleted row's number is never handed out again, and the
    /// immutability guards still hold once a row is numbered.
    #[tokio::test]
    async fn address_numbers_backfill_in_creation_order_and_are_never_reused() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("address-numbers.turso.db"))
            .await
            .unwrap();
        let named = |name: &str| {
            TURSO_MIGRATIONS
                .iter()
                .find(|migration| migration.name() == name)
                .copied()
                .expect("the migration is in the private lineage")
        };
        let (shared, private) = (named("address_numbers"), named("operator_address_numbers"));
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != "address_numbers")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','P','p','/tmp/p',1,1), ('q','default','Q','q','/tmp/q',1,1);
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('c','p','s','requested','operator','review_check','recorded',30,30,30),
                    ('a','p','s','requested','operator','review_check','recorded',10,10,10),
                    ('z','q','s','requested','operator','review_check','recorded',5,5,5),
                    ('b','p','s','requested','operator','review_check','recorded',20,20,20);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('o2','p','c','t','rust','i2','env',0,'passed',1,1,1,1,2,1,'manual','ok'),
                    ('o1','p','c','t','rust','i1','env',0,'passed',1,1,1,1,1,1,'manual','ok');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m2','project','a','second',2), ('m1','project','a','first',1);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('r2','j','run','p',2), ('r3','k','run','p',0), ('r1','j','run','p',1);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om2','p','h','j','app','second',2), ('om1','p','h','j','app','first',1);
            INSERT INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
              VALUES('cohort','default','rebuild','open',1,1);
            INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at)
              VALUES('q2','default','rebuild','t','cohort','declined',2,2),
                    ('q1','default','rebuild','t','cohort','open',1,1);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared, private])
            .run(&db)
            .await
            .unwrap();

        for (sql, expected) in [
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_requests ORDER BY id)",
                "a:1 b:2 c:3 z:1",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_result_observations ORDER BY id)",
                "o1:1 o2:2",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages ORDER BY id)",
                "m1:1 m2:2",
            ),
            (
                "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests ORDER BY request_id)",
                "r1:1 r2:2 r3:1",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM operator_messages ORDER BY id)",
                "om1:1 om2:2",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM requests ORDER BY id)",
                "q1:1 q2:2",
            ),
        ] {
            assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
        }

        db.execute_script(
            "
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('d','p','s','requested','operator','review_check','recorded',40,40,40);
            DELETE FROM check_requests WHERE id = 'd';
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('e','p','s','requested','operator','review_check','recorded',50,50,50);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('oq','q','c','t','rust','iq','env',0,'passed',1,1,1,1,3,1,'manual','ok');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m3','project','a','third',3);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('rn','n','run','p',3);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om3','p','h','j','app','third',3);
            INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at)
              VALUES('q3','default','rebuild','t','cohort','open',3,3);
            ",
        )
        .await
        .unwrap();
        for (sql, expected) in [
            ("SELECT number FROM check_requests WHERE id = 'e'", 5),
            (
                "SELECT number FROM check_result_observations WHERE id = 'oq'",
                1,
            ),
            ("SELECT number FROM messages WHERE id = 'm3'", 3),
            (
                "SELECT number FROM run_batch_requests WHERE request_id = 'rn'",
                1,
            ),
            ("SELECT number FROM operator_messages WHERE id = 'om3'", 3),
            ("SELECT number FROM requests WHERE id = 'q3'", 3),
        ] {
            assert_eq!(query_i64(&db, sql).await.unwrap(), expected, "{sql}");
        }

        assert!(db
            .execute(
                "UPDATE check_result_observations SET output_tail = 'x' WHERE id = 'o1'",
                ()
            )
            .await
            .is_err());
        assert!(db
            .execute("UPDATE requests SET updated_at = 9 WHERE id = 'q2'", ())
            .await
            .is_err());

        // cairn/7793: under the first triggers a writer's `INSERT OR IGNORE`
        // swallowed the counter's bump, so its row repeated the number before
        // it. The repair keeps the earliest holder and renumbers the rest past
        // their scope's highest number, and the new triggers keep counting.
        // The engine no longer swallows the bump, so the rows it left are
        // written with their repeated numbers directly, which leaves the
        // counters unbumped just as it did.
        db.execute_script(
            "
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r5','j','run','p',5,2);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r4','j','run','p',4,2);
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
              VALUES('m4','project','a','fourth',4,3);
            ",
        )
        .await
        .unwrap();
        let repair = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.name().ends_with("address_numbers_policy_safe"))
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(repair.len(), 2);
        MigrationRunner::new(repair).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT OR IGNORE INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('r6','j','run','p',6);
            INSERT OR IGNORE INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m5','project','a','fifth',5);
            INSERT OR IGNORE INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om4','p','h','j','app','fourth',4);
            ",
        )
        .await
        .unwrap();
        for (sql, expected) in [
            (
                "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests WHERE job_id = 'j' ORDER BY request_id)",
                "r1:1 r2:2 r4:3 r5:4 r6:5",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages WHERE id IN ('m3','m4','m5') ORDER BY id)",
                "m3:3 m4:4 m5:5",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM operator_messages WHERE id IN ('om3','om4') ORDER BY id)",
                "om3:3 om4:4",
            ),
            (
                "SELECT group_concat(kind || ':' || last, ' ') FROM (SELECT * FROM address_counters WHERE scope IN ('j', '') AND kind IN ('run_batch','message') ORDER BY kind)",
                "message:5 run_batch:5",
            ),
        ] {
            assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
        }

        // cairn/7866: any number still repeated is renumbered past its scope
        // (the earliest holder keeping it), and the private store then
        // refuses a repeat outright.
        db.execute_script(
            "
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms, number)
              VALUES('f','p','s','requested','operator','review_check','recorded',60,60,60,5);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail,number)
              VALUES('o3','p','c','t','rust','i3','env',0,'passed',1,1,1,1,9,1,'manual','ok',2);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r7','j','run','p',7,5);
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
              VALUES('m6','project','a','sixth',6,5);
            ",
        )
        .await
        .unwrap();
        let unique = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.name() == "address_numbers_unique")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(unique.len(), 1);
        MigrationRunner::new(unique).run(&db).await.unwrap();
        for (sql, expected) in [
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_requests WHERE id IN ('e','f') ORDER BY id)",
                "e:5 f:6",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_result_observations WHERE project_id = 'p' ORDER BY id)",
                "o1:1 o2:2 o3:3",
            ),
            (
                "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests WHERE request_id IN ('r6','r7') ORDER BY request_id)",
                "r6:5 r7:6",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages WHERE id IN ('m5','m6') ORDER BY id)",
                "m5:5 m6:6",
            ),
        ] {
            assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
        }
        db.execute(
            "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('o4','p','c','t','rust','i4','env',0,'passed',1,1,1,1,10,1,'manual','ok')",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            query_i64(
                &db,
                "SELECT number FROM check_result_observations WHERE id = 'o4'"
            )
            .await
            .unwrap(),
            4
        );
        assert!(db
            .execute(
                "INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
                 VALUES('m7','project','a','seventh',7,6)",
                ()
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn pin_backfill_separates_pin_outcomes_from_delivery_failures() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("state-card-pin-attempts.turso.db"))
                .await
                .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != "state_card_pin_attempts")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        // `channel_state_card` is runner-local and references nothing, so the
        // rows stand alone. All four share one conversation, because that is the
        // scope in which a later successful pin is read as repairing an earlier
        // failure. 1_000_000 is the table's newest `updated_at`, the clock the
        // one-day revival window is measured against; card 1 is the trap, pinned
        // long before card 2's failure but edited long after it.
        db.execute_script(
            "
            INSERT INTO channel_state_card(provider, conversation, subject_uri, target_uri,
                project_key, job_id, pinned, status, attempts, next_attempt_at, last_error,
                created_at, updated_at)
            VALUES
              ('discord','c','cairn://p/cairn/1/1/a','cairn://p/cairn/1','cairn','j1',
               1,'settled',0,0,NULL,100,1000000),
              ('discord','c','cairn://p/cairn/2/1/a','cairn://p/cairn/2','cairn','j2',
               0,'failed',8,123,'could not pin Discord message: Missing Permissions',500,999000),
              ('discord','c','cairn://p/cairn/3/1/a','cairn://p/cairn/3','cairn','j3',
               0,'failed',8,123,'could not pin Discord message: Missing Permissions',200,800000),
              ('discord','c','cairn://p/cairn/4/1/a','cairn://p/cairn/4','cairn','j4',
               0,'failed',8,123,'Discord edit failed: 500',300,950000);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![private_state_card_pin_attempts!()])
            .run(&db)
            .await
            .unwrap();

        /// One card's whole pin-and-delivery outcome as `status
        /// pin_attempted_at pin_error attempts last_error`, absent values
        /// rendered as `-1`/`-`.
        macro_rules! outcome {
            ($subject:literal) => {
                concat!(
                    "SELECT status || ' ' || COALESCE(pin_attempted_at, -1) || ' '",
                    " || COALESCE(pin_error, '-') || ' ' || attempts || ' '",
                    " || COALESCE(last_error, '-') FROM channel_state_card",
                    " WHERE subject_uri = 'cairn://p/cairn/",
                    $subject,
                    "/1/a'"
                )
            };
        }

        assert_eq!(
            query_text(&db, outcome!("1")).await.unwrap(),
            "settled 100 - 0 -",
            "a card that is already pinned has spent its one attempt, so the first \
             sweep after upgrade must not pin it again — and it is dated by its \
             creation, not by its last edit at 1000000, which would forge a pin \
             success newer than card 2's failure and hide a live permission gap"
        );
        assert_eq!(
            query_text(&db, outcome!("2")).await.unwrap(),
            "live 500 could not pin Discord message: Missing Permissions 0 -",
            "a card the pin killed within the last day is revived to keep editing, \
             carrying the pin error in its own slot"
        );
        assert_eq!(
            query_text(&db, outcome!("3")).await.unwrap(),
            "failed 200 could not pin Discord message: Missing Permissions 8 \
             could not pin Discord message: Missing Permissions",
            "an older pin-killed card records the attempt but stays failed: its agent \
             is long finished and reviving it would re-edit a historical thread"
        );
        assert_eq!(
            query_text(&db, outcome!("4")).await.unwrap(),
            "failed -1 - 8 Discord edit failed: 500",
            "a genuine delivery failure never attempted a pin, so it keeps its \
             retry state and gains no pin record"
        );
    }

    #[tokio::test]
    async fn memory_kill_migration_retires_only_unsupported_host_inference() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("kill-cause.db"))
            .await
            .unwrap();
        let previous = TURSO_MIGRATIONS
            .iter()
            .copied()
            .filter(|migration| migration.name() != "memory_kill_cause")
            .collect::<Vec<_>>();
        MigrationRunner::new(previous).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO command_resource_profiles
             (identity_version,command_identity,executor_class,os,arch,toolchain_fingerprint,
              sample_count,updated_at_unix_ms,confidence_millis,oom_victim_rss_bytes,
              oom_killed_at_unix_ms,oom_alone_machine_bytes)
             VALUES (1,'identity','device:bbs','linux','x86_64','rust',0,10,0,
                     17495982080,10,66482995200);
             INSERT INTO suite_memory_evidence
             (suite_key,executor_class,os,arch,oom_kill_count,oom_machine_total_bytes,
              updated_at_unix_ms,oom_kill_memory_brake)
             VALUES ('rust-tests','device:bbs','linux','x86_64',1,66482995200,10,1);",
        )
        .await
        .unwrap();
        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        let applied = runner.run(&db).await.unwrap();
        assert_eq!(applied.len(), 1, "{applied:?}");
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM command_resource_profiles WHERE oom_alone_machine_bytes IS NOT NULL").await.unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT oom_victim_rss_bytes FROM command_resource_profiles"
            )
            .await
            .unwrap(),
            17_495_982_080
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT oom_killed_at_unix_ms FROM command_resource_profiles"
            )
            .await
            .unwrap(),
            10
        );
        assert_eq!(
            query_i64(&db, "SELECT oom_kill_count FROM suite_memory_evidence")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM command_resource_profiles WHERE oom_event_json IS NOT NULL"
            )
            .await
            .unwrap(),
            0,
            "lossy legacy aggregates cannot manufacture causal events"
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM memory_kill_events")
                .await
                .unwrap(),
            0
        );
        assert!(runner.run(&db).await.unwrap().is_empty());
    }

    /// How a parent delete reaches one foreign key's child rows, as the pinned
    /// engine compiles it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ChildLookup {
        /// An index or rowid seek on the child: the cost follows the rows that
        /// reference the deleted parent.
        Seek,
        /// `Rewind` ... `Next` over the child: the cost follows the child
        /// table's size, however few rows reference the parent.
        Walk,
    }

    /// One child access in a parent delete's listing: the child table, the
    /// columns it matches on, and how it reaches them.
    #[derive(Debug)]
    struct ChildAccess {
        table: String,
        columns: BTreeSet<String>,
        lookup: ChildLookup,
    }

    /// What reading a child access needs beyond the listing: the column order
    /// of every index (a seek names its index, not its columns) and each
    /// table's `INTEGER PRIMARY KEY` rowid alias.
    struct LookupSchema {
        view: SchemaView,
        index_columns: HashMap<String, Vec<Option<String>>>,
        rowid_alias: HashMap<String, String>,
    }

    fn positions_a_cursor(opcode: &str) -> bool {
        matches!(
            opcode,
            "Rewind"
                | "Last"
                | "SeekGE"
                | "SeekGT"
                | "SeekLE"
                | "SeekLT"
                | "SeekRowid"
                | "NotExists"
        )
    }

    /// The child access `program[at]` starts on `object`, read from its first
    /// positioning instruction. A walk names its key by the `Column` reads it
    /// compares before stepping; a seek by its index's leading columns, as
    /// many as the seek key spans (`key=[a..b]`).
    fn child_access(
        program: &[Instr],
        at: usize,
        object: &Object,
        schema: &LookupSchema,
    ) -> Option<ChildAccess> {
        let instr = &program[at];
        let table = object.table().to_string();
        let rowid = || {
            schema
                .rowid_alias
                .get(&table)
                .map(|alias| BTreeSet::from([alias.clone()]))
        };
        let (lookup, columns) = match (instr.opcode.as_str(), object) {
            ("Rewind" | "Last", _) => {
                let prefix = format!("{table}.");
                let columns = program[at + 1..]
                    .iter()
                    .take_while(|next| {
                        matches!(
                            next.opcode.as_str(),
                            "Column"
                                | "IsNull"
                                | "NotNull"
                                | "Eq"
                                | "Ne"
                                | "Goto"
                                | "Copy"
                                | "Affinity"
                        )
                    })
                    .filter(|next| next.opcode == "Column" && next.p1 == instr.p1)
                    .filter_map(|next| {
                        let (_, read) = next.comment.split_once('=')?;
                        read.trim().strip_prefix(&prefix).map(str::to_string)
                    })
                    .collect();
                (ChildLookup::Walk, columns)
            }
            ("SeekGE" | "SeekGT" | "SeekLE" | "SeekLT", Object::Index { name, .. }) => {
                let span = instr.comment.split("key=[").nth(1)?.split(']').next()?;
                let (first, last) = span.split_once("..")?;
                let width =
                    last.trim().parse::<usize>().ok()? + 1 - first.trim().parse::<usize>().ok()?;
                let columns = schema
                    .index_columns
                    .get(name)?
                    .iter()
                    .take(width)
                    .cloned()
                    .collect::<Option<BTreeSet<String>>>()?;
                (ChildLookup::Seek, columns)
            }
            (
                "SeekGE" | "SeekGT" | "SeekLE" | "SeekLT" | "SeekRowid" | "NotExists",
                Object::Table(_),
            ) => (ChildLookup::Seek, rowid()?),
            _ => return None,
        };
        Some(ChildAccess {
            table,
            columns,
            lookup,
        })
    }

    /// Every child access a parent delete's listing makes, from two places.
    ///
    /// The reference count: before it deletes the parent row, the main program
    /// counts each child key's references to it, whatever the key's ON DELETE
    /// action. Each count opens the child with an `OpenRead` whose comment
    /// starts with `=` and bumps `FkCounter` by a positive amount (a negative
    /// one is the deleted row's own outgoing key, looked up in its parent).
    ///
    /// The action: each CASCADE or SET NULL key runs a subprogram ending in a
    /// `Halt` whose p4 reads `fk action`, and its first positioned cursor is
    /// the lookup of the child rows to change.
    fn child_accesses(listing: &Listing, schema: &LookupSchema) -> Vec<ChildAccess> {
        let mut accesses = Vec::new();
        let main = listing.main();
        for (at, open) in main.iter().enumerate() {
            if open.opcode != "OpenRead" || !open.comment.trim_start().starts_with('=') {
                continue;
            }
            let Some(object) = schema.view.object_at_root(open.p2) else {
                continue;
            };
            let end = main[at + 1..]
                .iter()
                .position(|instr| instr.opcode == "Close" && instr.p1 == open.p1)
                .map_or(main.len(), |offset| at + 1 + offset);
            let block = &main[at + 1..end];
            if !block
                .iter()
                .any(|instr| instr.opcode == "FkCounter" && instr.p1 > 0)
            {
                continue;
            }
            if let Some(offset) = block
                .iter()
                .position(|instr| instr.p1 == open.p1 && positions_a_cursor(&instr.opcode))
            {
                accesses.extend(child_access(main, at + 1 + offset, object, schema));
            }
        }
        for program in listing.subprograms() {
            if !program
                .iter()
                .any(|instr| instr.opcode == "Halt" && instr.p4 == "fk action")
            {
                continue;
            }
            let mut cursors: HashMap<i64, &Object> = HashMap::new();
            for (at, instr) in program.iter().enumerate() {
                if matches!(instr.opcode.as_str(), "OpenRead" | "OpenWrite") {
                    if let Some(object) = schema.view.object_at_root(instr.p2) {
                        cursors.insert(instr.p1, object);
                    }
                } else if positions_a_cursor(&instr.opcode) {
                    if let Some(object) = cursors.get(&instr.p1) {
                        accesses.extend(child_access(program, at, object, schema));
                    }
                    break;
                }
            }
        }
        accesses
    }

    /// A foreign key and how its parent's delete reaches the child rows.
    struct ForeignKeyLookup {
        child: String,
        /// The child's referencing columns in key order.
        columns: Vec<String>,
        parent: String,
        on_delete: String,
        /// `None` when the parent delete's listing shows no access the key
        /// could be matched to, which the census reports rather than guesses.
        lookup: Option<ChildLookup>,
    }

    impl ForeignKeyLookup {
        fn render(&self) -> String {
            format!(
                "{}({}) -> {} (ON DELETE {})",
                self.child,
                self.columns.join(", "),
                self.parent,
                self.on_delete
            )
        }
    }

    /// Every foreign key on `db`, with the child lookup its parent's delete
    /// compiles to, sorted by child.
    ///
    /// The census measures the engine rather than inferring from the schema.
    /// For each parent it compiles `DELETE FROM parent WHERE rowid = ?` and
    /// reads the plain `EXPLAIN` listing (`EXPLAIN QUERY PLAN` shows neither the
    /// reference count nor the actions) through `plan_audit`'s listing and
    /// schema view. A key walks when either its reference count or its action
    /// walks the child, and seeks when every access matched to it seeks.
    ///
    /// An index leading with the key's columns is not enough. On the Turso pin
    /// of c33fc394 (cairn/8709) the reference count seeks only through an index
    /// whose columns are exactly the key's: a dedicated index, or a
    /// single-column key's own PRIMARY KEY or UNIQUE autoindex. A child covered
    /// only by a wider index, a composite PRIMARY KEY or an ordinary index such
    /// as `(project_id, branch)`, is walked, while the cascade through that
    /// same index seeks (cairn/8859, cairn/8862). A self-referencing key
    /// follows the same rule: with an index on its column it seeks
    /// (`storage::retention::tests::the_engine_seeks_self_referencing_children`).
    async fn foreign_key_lookups(db: &LocalDb) -> Vec<ForeignKeyLookup> {
        let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        let tables = db
            .query_all(
                "SELECT name FROM sqlite_master WHERE type = 'table' \
                 AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%' \
                 ORDER BY name",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let mut keys = Vec::new();
        let mut index_columns = HashMap::new();
        let mut rowid_alias = HashMap::new();
        for table in &tables {
            let mut fk_rows = db
                .query_all(
                    format!("PRAGMA foreign_key_list({})", quote(table)),
                    (),
                    |row| {
                        Ok((
                            row.i64(0)?,
                            row.i64(1)?,
                            row.text(2)?,
                            row.text(3)?,
                            row.text(6)?,
                        ))
                    },
                )
                .await
                .unwrap();
            fk_rows.sort_by_key(|(id, seq, ..)| (*id, *seq));
            let mut by_id: BTreeMap<i64, ForeignKeyLookup> = BTreeMap::new();
            for (id, _seq, parent, from, on_delete) in fk_rows {
                by_id
                    .entry(id)
                    .or_insert_with(|| ForeignKeyLookup {
                        child: table.clone(),
                        columns: Vec::new(),
                        parent,
                        on_delete: on_delete.to_ascii_uppercase(),
                        lookup: None,
                    })
                    .columns
                    .push(from);
            }
            keys.extend(by_id.into_values());

            let indexes = db
                .query_all(format!("PRAGMA index_list({})", quote(table)), (), |row| {
                    row.text(1)
                })
                .await
                .unwrap();
            for index in indexes {
                let mut columns = db
                    .query_all(format!("PRAGMA index_info({})", quote(&index)), (), |row| {
                        Ok((row.i64(0)?, row.opt_text(2)?))
                    })
                    .await
                    .unwrap();
                columns.sort_by_key(|(seqno, _)| *seqno);
                index_columns.insert(index, columns.into_iter().map(|(_, name)| name).collect());
            }
            let primary_key = db
                .query_all(format!("PRAGMA table_info({})", quote(table)), (), |row| {
                    Ok((row.text(1)?, row.text(2)?, row.i64(5)?))
                })
                .await
                .unwrap()
                .into_iter()
                .filter(|(_, _, pk)| *pk > 0)
                .collect::<Vec<_>>();
            if let [(name, kind, _)] = primary_key.as_slice() {
                if kind.eq_ignore_ascii_case("INTEGER") {
                    rowid_alias.insert(table.clone(), name.clone());
                }
            }
        }

        let parents: Vec<String> = keys
            .iter()
            .map(|key| key.parent.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let (view, listings) = db
            .read(move |conn| {
                Box::pin(async move {
                    let view = SchemaView::load(conn, &[]).await?;
                    let mut listings = HashMap::new();
                    for parent in parents {
                        let sql = format!("DELETE FROM {} WHERE rowid = ?", quote(&parent));
                        listings.insert(parent, explain(conn, &sql).await?);
                    }
                    Ok((view, listings))
                })
            })
            .await
            .unwrap();
        let schema = LookupSchema {
            view,
            index_columns,
            rowid_alias,
        };
        let accesses: HashMap<&String, Vec<ChildAccess>> = listings
            .iter()
            .map(|(parent, listing)| (parent, child_accesses(listing, &schema)))
            .collect();

        for key in &mut keys {
            let wanted: BTreeSet<String> = key.columns.iter().cloned().collect();
            let matched = accesses[&key.parent].iter().filter(|access| {
                access.table == key.child
                    && match access.lookup {
                        ChildLookup::Seek => access.columns == wanted,
                        ChildLookup::Walk => wanted.is_subset(&access.columns),
                    }
            });
            key.lookup = matched
                .map(|access| access.lookup)
                .max_by_key(|lookup| *lookup == ChildLookup::Walk);
        }
        keys.sort_by_key(ForeignKeyLookup::render);
        keys
    }

    /// Foreign keys whose parent delete walks the child on the pinned engine,
    /// as `(lineage, child table, child columns, parent, owner)`. Each is a
    /// known cost a named issue owes a fix for, in the schema or the engine;
    /// listing it keeps the census green while the gap stays visible. An entry
    /// whose key seeks fails the census as stale. An empty list requires every
    /// child lookup to seek in every tested lineage.
    const PENDING_PARENT_DELETE_WALKS: &[(&str, &str, &str, &str, &str)] = &[];

    /// `docs/database.md` ("Deleting Rows With Dependents"): a parent delete
    /// reaches each foreign key's child rows by a seek, never a walk of the
    /// child table. See `foreign_key_lookups` for how the engine's bytecode is
    /// read, and `PENDING_PARENT_DELETE_WALKS` for the walks an issue owes.
    #[tokio::test]
    async fn every_parent_delete_seeks_its_children() {
        let private = migrated_db().await.unwrap();
        let mut walking = Vec::new();
        let mut unmeasured = Vec::new();
        let mut pending_seen = BTreeSet::new();
        let lineage = "private";
        for key in foreign_key_lookups(&private).await {
            match key.lookup {
                Some(ChildLookup::Seek) => {}
                None => unmeasured.push(format!("{lineage}: {}", key.render())),
                Some(ChildLookup::Walk) => {
                    let columns = key.columns.join(", ");
                    let pending = PENDING_PARENT_DELETE_WALKS.iter().position(
                        |(pending_lineage, child, pending_columns, parent, _)| {
                            *pending_lineage == lineage
                                && *child == key.child
                                && *pending_columns == columns
                                && *parent == key.parent
                        },
                    );
                    match pending {
                        Some(index) => {
                            pending_seen.insert(index);
                        }
                        None => walking.push(format!("{lineage}: {}", key.render())),
                    }
                }
            }
        }
        let stale: Vec<String> = PENDING_PARENT_DELETE_WALKS
            .iter()
            .enumerate()
            .filter(|(index, _)| !pending_seen.contains(index))
            .map(|(_, (lineage, child, columns, parent, owner))| {
                format!("{lineage}: {child}({columns}) -> {parent} ({owner})")
            })
            .collect();
        assert!(
            unmeasured.is_empty(),
            "the parent delete's EXPLAIN shows no child access for these foreign keys, so \
             the census cannot say whether they seek; read the listing and teach \
             `child_accesses` its shape:\n  {}",
            unmeasured.join("\n  ")
        );
        assert!(
            stale.is_empty(),
            "these pending parent-delete walks now seek; remove them from \
             PENDING_PARENT_DELETE_WALKS: {stale:?}"
        );
        assert!(
            walking.is_empty(),
            "{} foreign key(s) are walked on a parent delete, so each delete reads the whole \
             child table. Give the child a dedicated full index (no WHERE) on the key \
             column(s) in a migration, and confirm the walk is gone:\n  {}",
            walking.len(),
            walking.join("\n  ")
        );
    }

    /// The census's reader against a schema whose answer does not depend on
    /// the engine's index choice: a child with a dedicated index on its key
    /// seeks, and a child with no index on it walks.
    #[tokio::test]
    async fn the_census_reads_each_childs_lookup_from_the_bytecode() {
        let db = migrated_db().await.unwrap();
        db.execute_script(
            "CREATE TABLE census_parent (id TEXT PRIMARY KEY);
             CREATE TABLE census_indexed_child (
                 id INTEGER PRIMARY KEY,
                 parent_id TEXT REFERENCES census_parent(id) ON DELETE CASCADE
             );
             CREATE INDEX idx_census_indexed_child_parent ON census_indexed_child(parent_id);
             CREATE TABLE census_unindexed_child (
                 id INTEGER PRIMARY KEY,
                 parent_id TEXT REFERENCES census_parent(id)
             );",
        )
        .await
        .unwrap();
        let lookups: BTreeMap<String, Option<ChildLookup>> = foreign_key_lookups(&db)
            .await
            .into_iter()
            .filter(|key| key.parent == "census_parent")
            .map(|key| (key.child, key.lookup))
            .collect();
        assert_eq!(
            lookups,
            BTreeMap::from([
                ("census_indexed_child".to_string(), Some(ChildLookup::Seek)),
                (
                    "census_unindexed_child".to_string(),
                    Some(ChildLookup::Walk)
                ),
            ])
        );
    }

    /// Rows written before act bindings were salted lose the unsalted digest
    /// and keep everything else: the card still reads as an authority prompt,
    /// and the grant keeps its exact_act constraint, so it still parses and
    /// still covers nothing. A salted binding is left alone.
    #[tokio::test]
    async fn unsalted_act_digests_are_scrubbed_from_cards_and_grants() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("scrub-act-digests.turso.db"))
            .await
            .unwrap();
        let name = "scrub_unsalted_act_digests";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let scrub = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("the scrub is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        let unsalted = r#"{"algorithm":"sha256","encoding_version":1,"digest":"UNSALTED"}"#;
        let salted = r#"{"algorithm":"sha256","encoding_version":2,"salt":"SALT","digest":"KEEP"}"#;
        let card = format!(
            r#"{{"kind":"authority_request","verb":"write","authority":{{"summary":"s","facts":{{"act":{unsalted}}}}}}}"#
        );
        let crossing = r#"{"kind":"external_host_write","authority":{"facts":{"act":"UNSALTED-but-not-a-card"}}}"#;
        let modes = r#"{"constraint":"mutation_modes","modes":["update"]}"#;
        let mcp = r#"{"constraint":"mcp_config","fingerprint":{"algorithm":"sha256","encoding_version":1,"digest":"cfg"}}"#;
        let set = |constraints: &[&str]| {
            format!(
                r#"{{"version":3,"constraints":[{}]}}"#,
                constraints.join(",")
            )
        };
        let act = |binding: &str| format!(r#"{{"constraint":"exact_act","digest":{binding}}}"#);
        let grants = [
            ("settings", set(&[modes, &act(unsalted)])),
            ("mcp", set(&[modes, mcp, &act(unsalted)])),
            ("salted", set(&[modes, &act(salted)])),
        ];
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project', 'default', 'Project', 'project', '/tmp/project', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             INSERT INTO runs(id, job_id, created_at, updated_at) VALUES ('run', 'job', 1, 1);",
        )
        .await
        .unwrap();
        let mut script = String::new();
        for (id, tool_use, input) in [("card", "t1", card.as_str()), ("crossing", "t2", crossing)] {
            script.push_str(&format!(
                "INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, created_at)
                   VALUES ('{id}', 'run', '{tool_use}', 'write', '{input}', 1);\n"
            ));
        }
        for (id, constraints) in &grants {
            script.push_str(&format!(
                "INSERT INTO authority_grants(id, scope_key, place_kind, action, scope_json,
                   constraints_json, principal_json, audience_json, workspace_id, lifetime_kind,
                   lifetime_anchor, provenance_json, created_at)
                   VALUES ('{id}', 'k', 'settings', 'write', '{{}}', '{constraints}', '{{}}', '{{}}',
                     'default', 'once', 'perm', '{{}}', 1);\n"
            ));
        }
        db.execute_script(&script).await.unwrap();

        MigrationRunner::new(vec![scrub]).run(&db).await.unwrap();

        let card = query_text(
            &db,
            "SELECT tool_input FROM permission_requests WHERE id = 'card'",
        )
        .await
        .unwrap();
        assert!(!card.contains("UNSALTED"), "{card}");
        assert!(
            card.contains("authority_request") && card.contains("\"summary\""),
            "{card}"
        );
        let crossing = query_text(
            &db,
            "SELECT tool_input FROM permission_requests WHERE id = 'crossing'",
        )
        .await
        .unwrap();
        assert!(crossing.contains("UNSALTED-but-not-a-card"), "{crossing}");
        for (id, sql) in [
            (
                "settings",
                "SELECT constraints_json FROM authority_grants WHERE id = 'settings'",
            ),
            (
                "mcp",
                "SELECT constraints_json FROM authority_grants WHERE id = 'mcp'",
            ),
        ] {
            let stored = query_text(&db, sql).await.unwrap();
            assert!(!stored.contains("UNSALTED"), "{id}: {stored}");
            assert!(stored.contains("exact_act"), "{id}: {stored}");
        }
        let kept = query_text(
            &db,
            "SELECT constraints_json FROM authority_grants WHERE id = 'salted'",
        )
        .await
        .unwrap();
        assert!(kept.contains("KEEP") && kept.contains("SALT"), "{kept}");
    }

    /// The resource-embedding sweep's artifact walk reads only
    /// `idx_artifacts_embedding_scan`, on a freshly migrated database and on
    /// one upgraded to it. The statement is byte-for-byte
    /// `embeddings::resources::ARTIFACT_VERSIONS_SQL`. A plan line saying
    /// `COVERING INDEX` is not enough on its own: the bytecode must open no
    /// cursor on `artifacts` and never seek from an index entry into the table.
    #[tokio::test]
    async fn the_artifact_embedding_walk_reads_only_its_covering_index() {
        const ARTIFACT_VERSIONS: &str =
            "SELECT id, job_id, COALESCE(output_name, artifact_type), version, created_at, rowid
       FROM artifacts INDEXED BY idx_artifacts_embedding_scan
      WHERE job_id IS NOT NULL";
        const INDEX: &str = "idx_artifacts_embedding_scan";
        const MIGRATION: &str = "index_artifacts_embedding_scan";

        async fn assert_index_only(db: &LocalDb, lineage: &str) {
            assert_eq!(
                explain_plan(db, ARTIFACT_VERSIONS).await,
                [format!("SCAN artifacts USING COVERING INDEX {INDEX}")],
                "{lineage}"
            );
            let program = db
                .query_all(format!("EXPLAIN {ARTIFACT_VERSIONS}"), (), |row| {
                    Ok((row.text(1)?, row.text(7)?))
                })
                .await
                .unwrap();
            let opens: Vec<&str> = program
                .iter()
                .filter(|(opcode, _)| opcode == "OpenRead")
                .map(|(_, comment)| comment.as_str())
                .collect();
            assert!(
                opens.len() == 1 && opens[0].starts_with(&format!("index={INDEX}")),
                "{lineage}: only the covering index is opened: {program:#?}"
            );
            assert!(
                !program.iter().any(|(opcode, _)| matches!(
                    opcode.as_str(),
                    "DeferredSeek" | "SeekRowid" | "NotExists" | "SorterOpen"
                )),
                "{lineage}: no table seek and no sort: {program:#?}"
            );
            // And it runs: the index answers the statement it was named for.
            db.query_all(ARTIFACT_VERSIONS, (), |row| row.text(0))
                .await
                .unwrap();
        }

        let private = migrated_db().await.unwrap();
        assert_index_only(&private, "private").await;

        let lineage = "private";
        let migrations = TURSO_MIGRATIONS.to_vec();
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("artifact-embedding-scan.turso.db"))
                .await
                .unwrap();
        let before = migrations
            .iter()
            .take_while(|migration| migration.name() != MIGRATION)
            .copied()
            .collect::<Vec<_>>();
        assert!(
            before.len() < migrations.len(),
            "{lineage} carries {MIGRATION}"
        );
        MigrationRunner::new(before).run(&db).await.unwrap();
        assert_eq!(index_sql(&db, INDEX).await, None, "{lineage}");
        MigrationRunner::new(migrations).run(&db).await.unwrap();
        assert_index_only(&db, &format!("{lineage} upgraded")).await;
    }

    /// Deleting an event runs the `message_streams.final_event_id` foreign-key
    /// action (`ON DELETE SET NULL`), which Turso compiles into a subprogram.
    /// `EXPLAIN` lists every subprogram's opcodes after the delete's own, so the
    /// action's access path is part of the delete's program: it must open
    /// `idx_message_streams_final_event` and never `Rewind` (scan) the streams
    /// table (cairn/5584). Turso keeps no table statistics, so the program is
    /// the same however many streams exist; no fixture size or timing is needed
    /// to see a scan.
    #[tokio::test]
    async fn deleting_events_with_final_streams_does_not_scan_streams() {
        async fn delete_program(db: &LocalDb) -> Vec<(String, String)> {
            db.query_all("EXPLAIN DELETE FROM events WHERE id = 'e'", (), |row| {
                Ok((row.text(1)?, row.text(7)?))
            })
            .await
            .unwrap()
        }
        fn scans_streams(program: &[(String, String)]) -> bool {
            program
                .iter()
                .any(|(opcode, comment)| opcode == "Rewind" && comment.contains("message_streams"))
        }

        let db = migrated_db().await.unwrap();
        let program = delete_program(&db).await;
        assert!(
            program.iter().any(|(opcode, comment)| opcode == "OpenRead"
                && comment.contains("index=idx_message_streams_final_event")),
            "the final_event_id SET NULL action must seek its index: {program:#?}"
        );
        assert!(
            !scans_streams(&program),
            "deleting an event must not scan message_streams: {program:#?}"
        );

        // The action runs: enforcement is on, and it clears only the deleted
        // events' streams.
        db.execute_script(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('r', 'running', 1, 1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('e0', 'r', 's', 0, 1, 'assistant', '{}', 1),
                      ('e1', 'r', 's', 1, 1, 'assistant', '{}', 1),
                      ('e2', 'r', 's', 2, 1, 'assistant', '{}', 1);
             INSERT INTO message_streams(id, run_id, backend, sequence, status, final_event_id,
                                         created_at, updated_at)
               VALUES ('m0', 'r', 'b', 0, 'finalized', 'e0', 1, 1),
                      ('m1', 'r', 'b', 1, 'finalized', 'e1', 1, 1),
                      ('m2', 'r', 'b', 2, 'finalized', 'e2', 1, 1);
             DELETE FROM events WHERE id IN ('e1', 'e2');",
        )
        .await
        .unwrap();
        let nulled = db
            .query_one(
                "SELECT COUNT(*) FROM message_streams WHERE final_event_id IS NULL",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        let kept = db
            .query_one(
                "SELECT COUNT(*) FROM message_streams WHERE final_event_id IS NOT NULL",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(
            (nulled, kept),
            (2, 1),
            "deleted events' streams survive with final_event_id cleared; the rest are untouched"
        );

        // Without the index the same delete scans, so the assertions above can
        // tell the difference.
        db.execute("DROP INDEX idx_message_streams_final_event", ())
            .await
            .unwrap();
        let unindexed = delete_program(&db).await;
        assert!(
            scans_streams(&unindexed),
            "without its index the action must scan message_streams: {unindexed:#?}"
        );
    }

    /// The stored `CREATE INDEX` text for `name`, or `None` if it does not exist.
    async fn index_sql(db: &LocalDb, name: &str) -> Option<String> {
        let name = name.to_string();
        db.read(move |conn| {
            let name = name.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sql FROM sqlite_master WHERE type='index' AND name=?1",
                        (name,),
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                })
            })
        })
        .await
        .unwrap()
    }
}

#[cfg(test)]
mod rebuild_migration_tests {
    use super::*;
    use crate::storage::{LocalDb, MigrationRunner, RowExt};

    async fn text(db: &LocalDb, sql: &str) -> Option<String> {
        db.query_opt_text(sql, ()).await.unwrap()
    }

    async fn count(db: &LocalDb, sql: &str) -> i64 {
        db.query_opt_i64(sql, ()).await.unwrap().unwrap_or_default()
    }

    /// A database with base camp and a named camp, a camp post and an
    /// ordinary post (each with a comment), a camp membership row, a job's
    /// subscription with a suppressed wake, a read cursor and a queued receipt
    /// owed for a camp: the camps go, the posts and the job's rows survive
    /// intact, and the queued receipt names the project reason.
    #[tokio::test]
    async fn dropping_camps_keeps_posts_and_job_subscriptions() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.keep().join("drop-camps.db"))
            .await
            .unwrap();
        let at = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "drop_camps")
            .expect("the drop camps migration is registered");
        MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO threads(id, project_id, name, status, created_at, updated_at)
               VALUES ('ta', 'p', 'alpha', 'active', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('j1', 'p', 'running', 1, 1);
             INSERT INTO camps(id, project_id, slug, title, kind, status, created_at, updated_at)
               VALUES ('cb', 'p', 'base', 'Base camp', 'base', 'active', 1, 1),
                      ('cx', 'p', 'x', 'X', 'camp', 'active', 2, 2);
             INSERT INTO wake_subscriptions(id, source_kind, camp_id, subject_key, subject_json, created_at, updated_at)
               VALUES ('member', 'camp', 'cx', 'ta', '{}', 3, 3);
             INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at)
               VALUES ('watch', 'j1', 'issue', 'cairn://p/prj/1', 'muted', 'agent', 4, 4);
             INSERT INTO suppressed_wakes(id, subscription_id, job_id, source_kind, created_at, updated_at)
               VALUES ('kept', 'watch', 'j1', 'issue', 5, 5),
                      ('orphan', 'member', 'j1', 'camp', 5, 5);
             INSERT INTO posts(id, project_id, content, author_principal_json, appearance_snapshot_json, created_at, camp_id)
               VALUES (1, 'p', 'to camp x', '{}', '{}', 6, 'cx'),
                      (2, 'p', 'to the project', '{}', '{}', 7, NULL);
             INSERT INTO post_comments(post_id, content, author_principal_json, appearance_snapshot_json)
               VALUES (1, 'on the camp post', '{}', '{}'), (2, 'on the plain post', '{}', '{}');
             INSERT INTO camp_read_cursors(reader, camp_id, seen_through_post_id, seen_at)
               VALUES ('operator', 'cx', 1, 8);
             INSERT INTO delivery_receipts(id, fact_key, recipient_kind, recipient_id, project_id, fact_row_id, level, reasons_json, state, created_at, updated_at)
               VALUES ('queued', 'fact_log:camp_notice:1', 'thread', 'ta', 'p', 1, 'passive',
                       '[{\"kind\":\"camp\",\"camp\":\"cb\",\"level\":\"passive\"}]', 'queued', 1, 1),
                      ('history', 'fact_log:camp_notice:2', 'thread', 'ta', 'p', 2, 'passive',
                       '[{\"kind\":\"camp\",\"camp\":\"cb\",\"level\":\"passive\"}]', 'delivered', 1, 1);",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
            .run(&db)
            .await
            .unwrap();

        for gone in ["camps", "camp_read_cursors"] {
            assert!(
                db.query_opt_i64(format!("SELECT COUNT(*) FROM {gone}"), ())
                    .await
                    .is_err(),
                "{gone} is dropped"
            );
        }
        assert!(db
            .query_opt_text("SELECT camp_id FROM posts", ())
            .await
            .is_err());
        let posts = db
            .query_all(
                "SELECT id, project_id, content FROM posts ORDER BY id",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            posts,
            [
                (1, "p".to_string(), "to camp x".to_string()),
                (2, "p".to_string(), "to the project".to_string())
            ],
            "a camp post stays an ordinary project post"
        );
        assert_eq!(count(&db, "SELECT COUNT(*) FROM post_comments").await, 2);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM wake_subscriptions").await,
            1,
            "only the job's subscription is left"
        );
        assert_eq!(
            text(
                &db,
                "SELECT subscription_id FROM suppressed_wakes WHERE id = 'kept'"
            )
            .await
            .as_deref(),
            Some("watch")
        );
        assert_eq!(
            text(
                &db,
                "SELECT subscription_id FROM suppressed_wakes WHERE id = 'orphan'"
            )
            .await,
            None
        );
        assert!(
            db.execute(
                "INSERT INTO wake_subscriptions(id, source_kind, created_at, updated_at)
                 VALUES ('ownerless', 'fact', 1, 1)",
                (),
            )
            .await
            .is_err(),
            "every subscription belongs to a job"
        );
        assert_eq!(
            text(
                &db,
                "SELECT reasons_json FROM delivery_receipts WHERE id = 'queued'"
            )
            .await
            .as_deref(),
            Some(r#"[{"kind":"project","camp":"cb","level":"passive"}]"#)
        );
        assert!(text(
            &db,
            "SELECT reasons_json FROM delivery_receipts WHERE id = 'history'"
        )
        .await
        .unwrap()
        .contains("\"kind\":\"camp\""));
        let violations = db
            .query_all("PRAGMA foreign_key_check", (), |row| row.text(0))
            .await
            .unwrap();
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// `thread_address_aliases` folds the cutover's migrated issue numbers into
    /// the alias table and rebuilds `threads` without the column: rows and what
    /// references them survive by id, a child keeps its parent and its
    /// parent's revision, and the name rule still holds.
    #[tokio::test]
    async fn thread_address_aliases_folds_migrated_numbers_and_keeps_threads() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("aliases.turso.db"))
            .await
            .unwrap();
        let name = "thread_address_aliases";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let target = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .expect("thread_address_aliases is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO threads(id, project_id, name, migrated_from_number, hierarchy_revision, created_at, updated_at)
               VALUES('t-general','p','general',3404,0,5,5), ('t-harness','p','harness',NULL,3,1,1);
             INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES('c-probe','p','probe','t-harness',2,2);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
               VALUES('i1','p',1,'Owned','t-general',1,1);",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        for (sql, expected) in [
            (
                "SELECT COUNT(*) FROM thread_address_aliases
                  WHERE project_id = 'p' AND parent_thread_id IS NULL AND name = '3404'
                    AND thread_id = 't-general' AND kind = 'migrated_number' AND created_at = 5",
                1,
            ),
            ("SELECT COUNT(*) FROM thread_address_aliases", 1),
            (
                "SELECT COUNT(*) FROM threads WHERE id = 'c-probe' AND parent_thread_id = 't-harness'",
                1,
            ),
            (
                "SELECT hierarchy_revision FROM threads WHERE id = 't-harness'",
                3,
            ),
            (
                "SELECT COUNT(*) FROM issues i JOIN threads t ON t.id = i.parent_thread_id",
                1,
            ),
        ] {
            assert_eq!(count(&db, sql).await, expected, "{sql}");
        }
        assert!(db
            .query_opt_i64("SELECT migrated_from_number FROM threads LIMIT 1", ())
            .await
            .is_err());
        assert!(db
            .execute_script(
                "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                   VALUES('t-dup','p','general',9,9);"
            )
            .await
            .is_err());
        assert!(db
            .execute_script(
                "INSERT INTO thread_address_aliases(project_id, name, thread_id, kind, created_at)
                   VALUES('p','3404','t-harness','renamed',9);"
            )
            .await
            .is_err());
    }

    /// `child_threads` rebuilds `threads`, which thirteen tables reference.
    /// Existing threads and the rows hanging off them survive by id (a plain
    /// key, a CASCADE key and a SET NULL key), arrive top-level at revision 0,
    /// and the two partial unique indexes replace the table-wide name rule.
    #[tokio::test]
    async fn child_threads_rebuild_keeps_threads_and_their_referencing_rows() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("child-threads.turso.db"))
            .await
            .unwrap();
        let name = "child_threads";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let target = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .expect("child_threads is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES('t-exec','p','execution',1,1), ('t-harness','p','harness',1,1);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
               VALUES('i1','p',1,'Owned','t-exec',1,1), ('i2','p',2,'Owned too','t-harness',1,1);
             INSERT INTO thread_db_grants(id, project_id, thread_id, issue_id, tables_json, granted_by, granted_at)
               VALUES('g1','p','t-exec','i2','[\"journal\"]','t-exec',1);
             INSERT INTO metrics(id, project_id, name, owner_thread_id, owner_name, source_kind,
                                 created_by, created_at_ms, updated_at_ms)
               VALUES(1,'p','latency.p95','t-harness','harness','push','t-harness',1,1);",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM threads WHERE id IN ('t-exec','t-harness')
                   AND parent_thread_id IS NULL AND hierarchy_revision = 0"
            )
            .await,
            2
        );
        for (sql, expected) in [
            (
                "SELECT COUNT(*) FROM issues i JOIN threads t ON t.id = i.parent_thread_id",
                2,
            ),
            (
                "SELECT COUNT(*) FROM thread_db_grants g JOIN threads t ON t.id = g.thread_id
                  WHERE g.id = 'g1' AND t.name = 'execution'",
                1,
            ),
            (
                "SELECT COUNT(*) FROM metrics m JOIN threads t ON t.id = m.owner_thread_id
                  WHERE m.id = 1 AND t.name = 'harness'",
                1,
            ),
        ] {
            assert_eq!(count(&db, sql).await, expected, "{sql}");
        }

        // A second top-level `execution` is still refused.
        assert!(db
            .execute_script(
                "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                   VALUES('t-dup','p','execution',2,2);"
            )
            .await
            .is_err());
        // A child of that name is accepted under each parent, once.
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES('c-exec','p','execution','t-exec',2,2), ('c-harness','p','execution','t-harness',2,2);",
        )
        .await
        .unwrap();
        assert!(db
            .execute_script(
                "INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
                   VALUES('c-dup','p','execution','t-exec',3,3);"
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn operator_act_migration_preserves_ceremony_receipts() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("ceremonies.turso.db"))
            .await
            .unwrap();
        let name = "operator_act_ceremonies";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("operator act migration");
        MigrationRunner::new(before).run(&db).await.unwrap();

        let request = format!("skc_{}", "1".repeat(32));
        let secret = format!("skc_{}", "2".repeat(32));
        db.execute_script(format!(
            "INSERT INTO security_key_ceremonies
                (id,installation_id,credential_scope,purpose,client_data_hash,context_json,
                 state,created_at_ms,expires_at_ms,settled_at_ms)
             VALUES
                ('{request}','install','desktop','operator_request',zeroblob(32),'{{}}','consumed',1,100,2),
                ('{secret}','install','desktop','secret_store',zeroblob(32),'{{}}','consumed',1,100,2);
             INSERT INTO security_key_proofs
                (ceremony_id,attempt_id,authorization_event_id,key_id,algorithm,protocol,
                 user_verified,sign_count,coverage_json,client_data_hash,authenticator_data,
                 signature,verified_at_ms)
             VALUES ('{request}','attempt','event','key','ed25519','ctap2',
                     0,42,'{{}}',zeroblob(32),zeroblob(37),x'00',2);
             INSERT INTO security_key_effect_claims
                (ceremony_id,act,key_id,algorithm,protocol,user_verified,sign_count,
                 coverage_json,client_data_hash,authenticator_data,signature,claimed_at_ms,outcome)
             VALUES ('{secret}','reset','key','ed25519','ctap2',0,43,
                     '{{}}',zeroblob(32),zeroblob(37),x'00',2,'claimed');"
        )).await.unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        assert_eq!(
            db.query_opt_i64(
                "SELECT p.sign_count FROM security_key_proofs p
                 JOIN security_key_ceremonies c ON c.id=p.ceremony_id WHERE c.state='consumed'",
                (),
            )
            .await
            .unwrap(),
            Some(42)
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT p.sign_count FROM security_key_effect_claims p
                 JOIN security_key_ceremonies c ON c.id=p.ceremony_id WHERE c.state='consumed'",
                (),
            )
            .await
            .unwrap(),
            Some(43)
        );

        let act = format!("skc_{}", "3".repeat(32));
        db.execute_script(format!(
            "INSERT INTO security_key_ceremonies
                (id,installation_id,credential_scope,purpose,client_data_hash,context_json,
                 state,created_at_ms,expires_at_ms)
             VALUES ('{act}','install','desktop','operator_act',zeroblob(32),'{{}}','open',20,100);"
        ))
        .await
        .unwrap();
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM security_key_ceremonies").await,
            3
        );
    }

    /// The `operator` kind rebuilds `channel_outbound`: every row of every
    /// earlier kind and status keeps every value (attempts, guids, schedules),
    /// gains a NULL `read_at`, and the CHECK still refuses a kind it never
    /// named.
    #[tokio::test]
    async fn operator_messages_rebuild_keeps_every_outbound_row() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("operator-messages.turso.db"))
            .await
            .unwrap();
        let name = "operator_messages";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("operator_messages is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        let kinds = ["question", "permission", "review", "route", "message"];
        let statuses = [
            "pending",
            "sent",
            "cleanup_pending",
            "resolved",
            "failed",
            "expired",
        ];
        let mut script = String::new();
        let mut expected = Vec::new();
        for (k, kind) in kinds.iter().enumerate() {
            for (s, status) in statuses.iter().enumerate() {
                let n = k * statuses.len() + s;
                let row = format!(
                    "o{n}|imessage|{kind}|ref-{n}|imessage:+1555|job-{k}|text {n}|text|{{\"n\":{n}}}|{status}|g{n}|c{n}|{n}|{sent}|{resolved}|err {n}|{s}|{next}|{last}",
                    sent = 100 + n,
                    resolved = 200 + n,
                    next = 300 + n,
                    last = 400 + n,
                );
                script.push_str(&format!(
                    "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, job_id,
                       rendered_text, rendering, options_json, status, provider_guid, caption_guid,
                       created_at, sent_at, resolved_at, last_error, attempts, next_attempt_at, last_attempt_at)
                     VALUES ('o{n}', 'imessage', '{kind}', 'ref-{n}', 'imessage:+1555', 'job-{k}',
                       'text {n}', 'text', '{{\"n\":{n}}}', '{status}', 'g{n}', 'c{n}',
                       {n}, {sent}, {resolved}, 'err {n}', {s}, {next}, {last});\n",
                    sent = 100 + n,
                    resolved = 200 + n,
                    next = 300 + n,
                    last = 400 + n,
                ));
                expected.push(row);
            }
        }
        db.execute_script(&script).await.unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        let survived = db
            .query_all(
                "SELECT id || '|' || channel || '|' || kind || '|' || binding_ref || '|' ||
                        conversation || '|' || job_id || '|' || rendered_text || '|' || rendering
                        || '|' || options_json || '|' || status || '|' || provider_guid || '|' ||
                        caption_guid || '|' || created_at || '|' || sent_at || '|' || resolved_at
                        || '|' || last_error || '|' || attempts || '|' || next_attempt_at || '|' ||
                        last_attempt_at
                   FROM channel_outbound ORDER BY created_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(survived, expected);
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM channel_outbound WHERE read_at IS NOT NULL"
            )
            .await,
            0
        );

        db.execute_script(
            "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, rendered_text,
               rendering, status, created_at)
             VALUES ('op', 'imessage', 'operator', 'operator:m1', 'imessage:+1555', 'hi', 'text',
               'pending', 999);",
        )
        .await
        .unwrap();
        assert!(db
            .execute_script(
                "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation,
                   rendered_text, rendering, status, created_at)
                 VALUES ('bogus', 'imessage', 'bogus', 'b', 'imessage:+1555', 'x', 'text',
                   'pending', 1);",
            )
            .await
            .is_err());

        for index in [
            "idx_channel_outbound_status_created",
            "idx_channel_outbound_provider_guid",
            "idx_channel_outbound_caption_guid",
            "idx_channel_outbound_conversation",
            "operator_messages_project",
            "operator_messages_sender",
            "operator_messages_headline",
            "operator_messages_waiting",
        ] {
            assert_eq!(
                count(
                    &db,
                    &format!(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = '{index}'"
                    )
                )
                .await,
                1,
                "{index} exists"
            );
        }
    }

    #[tokio::test]
    async fn decision_feedback_preserves_seeded_ambient_labels_and_cursor() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("decision-feedback.turso.db"))
            .await
            .unwrap();
        let name = "route_decision_feedback";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("feedback migration");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO ambient_routing_feedback
             (id,project_key,event_id,recipient_thread,outcome,pick,probability,measured_by,revision,picks_json,addresses_from,verdict,reroute_to,note,labelled_by,first_labelled_at,labelled_at,engaged,engaged_by,engagement_checked_at,event_at,swept_at)
             VALUES (41,'cairn',7,'cairn://p/cairn/devops','admitted','devops',0.9,'native','rev','[]','firings','reroute','cairn://p/cairn/docs','note','operator',10,20,1,'cairn://p/cairn/docs',30,1,2),
                    (42,'cairn',8,NULL,'below_threshold',NULL,NULL,NULL,NULL,NULL,'none',NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,31,3,4);
             INSERT INTO ambient_routing_feedback_cursor VALUES (1,99);"
        ).await.unwrap();
        MigrationRunner::new(vec![target]).run(&db).await.unwrap();
        let row = super::super::route_feedback::get(&db, 41)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                row.route_id.as_str(),
                row.decision_node.as_str(),
                row.question.as_str(),
                row.source.as_str()
            ),
            ("ambient-channel", "pick", "thread", "channel_message")
        );
        assert_eq!(
            (
                row.event_id,
                row.probability,
                row.first_labelled_at,
                row.labelled_at,
                row.engaged,
                row.engagement_checked_at
            ),
            (7, Some(0.9), Some(10), Some(20), Some(true), Some(30))
        );
        assert_eq!(
            (
                row.verdict.as_deref(),
                row.note.as_deref(),
                row.revision.as_deref(),
                row.reroute_to.as_deref(),
                row.labelled_by.as_deref()
            ),
            (
                Some("reroute"),
                Some("note"),
                Some("rev"),
                Some("cairn://p/cairn/docs"),
                Some("operator")
            )
        );
        let refused = super::super::route_feedback::get(&db, 42)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refused.question_text, None);
        assert_eq!(refused.recipient_thread, None);
        assert_eq!(refused.outcome, "below_threshold");
        assert_eq!(
            super::super::route_feedback::sweep_cursor(&db)
                .await
                .unwrap(),
            99
        );
        assert_eq!(count(&db,"SELECT COUNT(*) FROM sqlite_master WHERE name IN ('ambient_routing_feedback','ambient_routing_feedback_cursor')").await,0);
    }

    #[tokio::test]
    async fn retiring_channel_following_drops_follows_and_keeps_every_inbound_row() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-following.turso.db"))
            .await
            .unwrap();
        let name = "retire_channel_following";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("retire_channel_following is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        db.execute_script(
            "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, followed_at, cursor_rowid, suppressed_updates,
               selected_at)
             VALUES ('imessage', 'imessage:legacy', 'cairn://p/cairn/1', 'follow', 7, 100, 42, 3, 150),
                    ('imessage', 'imessage:legacy', 'cairn://p/cairn/2', 'follow', 7, 110, 0, 0, NULL),
                    ('discord', 'discord:g/c1', 'cairn://p/cairn/general', 'structural', 15, 200, 0, 0, NULL),
                    ('discord', 'discord:g/c2', 'cairn://p/cairn', 'ambient', 8, 300, 0, 0, NULL);
             INSERT INTO channel_inbound(id, channel, provider_guid, sender, text, received_at,
               acknowledged_at, rejection_reason, conversation, target_uri, binding_kind,
               addressed_by, message_guid)
             VALUES ('i1', 'imessage', 'g1', '+1555', 'via follow', 10, 11, NULL,
                       'imessage:+1555', 'cairn://p/cairn/1', 'follow', NULL, 'm1'),
                    ('i2', 'discord', 'g2', 'u1', 'structural', 20, NULL, NULL,
                       'discord:g/c1', 'cairn://p/cairn/general', 'structural', NULL, NULL),
                    ('i3', 'discord', 'g3', 'u1', 'ambient', 30, 31, NULL,
                       'discord:g/c2', 'cairn://p/cairn/general', 'ambient', '@general', 'm3'),
                    ('i4', 'discord', 'g4', 'u2', 'unbound', 40, NULL, 'unbound_conversation',
                       'discord:g/c3', NULL, 'none', NULL, NULL),
                    ('i5', 'imessage', NULL, '+1555', 'legacy', 50, NULL, NULL,
                       NULL, NULL, NULL, NULL, NULL);",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        let bindings = db
            .query_all(
                "SELECT provider || '|' || conversation || '|' || target_uri || '|' ||
                        binding_kind || '|' || message_classes || '|' || bound_at
                   FROM channel_conversation_binding ORDER BY bound_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            bindings,
            [
                "discord|discord:g/c1|cairn://p/cairn/general|structural|15|200",
                "discord|discord:g/c2|cairn://p/cairn|ambient|8|300",
            ]
        );

        let inbound = db
            .query_all(
                "SELECT id || '|' || channel || '|' || COALESCE(provider_guid, '-') || '|' ||
                        sender || '|' || text || '|' || received_at || '|' ||
                        COALESCE(acknowledged_at, '-') || '|' || COALESCE(rejection_reason, '-')
                        || '|' || COALESCE(conversation, '-') || '|' || COALESCE(target_uri, '-')
                        || '|' || COALESCE(binding_kind, '-') || '|' || COALESCE(addressed_by, '-')
                        || '|' || COALESCE(message_guid, '-')
                   FROM channel_inbound ORDER BY received_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            inbound,
            [
                "i1|imessage|g1|+1555|via follow|10|11|-|imessage:+1555|cairn://p/cairn/1|none|-|m1",
                "i2|discord|g2|u1|structural|20|-|-|discord:g/c1|cairn://p/cairn/general|structural|-|-",
                "i3|discord|g3|u1|ambient|30|31|-|discord:g/c2|cairn://p/cairn/general|ambient|@general|m3",
                "i4|discord|g4|u2|unbound|40|-|unbound_conversation|discord:g/c3|-|none|-|-",
                "i5|imessage|-|+1555|legacy|50|-|-|-|-|-|-|-",
            ]
        );

        db.execute_script(
            "INSERT INTO channel_inbound(id, channel, sender, text, received_at, rejection_reason,
               conversation, binding_kind)
             VALUES ('i6', 'imessage', '+1555', 'nowhere', 60, 'no_default_thread',
               'imessage:+1555', 'none');",
        )
        .await
        .unwrap();
        for refused in [
            "INSERT INTO channel_inbound(id, channel, sender, text, received_at, binding_kind)
             VALUES ('i7', 'imessage', '+1555', 'x', 70, 'follow');",
            "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, bound_at)
             VALUES ('imessage', 'imessage:legacy', 'cairn://p/cairn/3', 'follow', 7, 400);",
            "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, bound_at)
             VALUES ('discord', 'discord:g/c4', 'cairn://p/cairn', 'ambient', 7, 400);",
        ] {
            assert!(db.execute_script(refused).await.is_err(), "{refused}");
        }

        let index_count = |index: &str| {
            format!("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = '{index}'")
        };
        assert_eq!(
            count(&db, &index_count("channel_conversation_binding_focus")).await,
            0
        );
        for index in [
            "channel_conversation_binding_structural",
            "channel_conversation_binding_ambient",
            "idx_channel_binding_target",
            "idx_channel_inbound_received",
            "idx_channel_inbound_target",
            "idx_channel_inbound_conversation",
        ] {
            assert_eq!(count(&db, &index_count(index)).await, 1, "{index} exists");
        }
    }

    /// The `queue_placement_retirement` rebuild of `attention_pushes` keeps
    /// every row and every value, delivery receipts included, and retires only
    /// the pending legacy placement bundle (no `$.placements`), clearing its
    /// fingerprint. The widened CHECK, the four indexes and the conflict-episode
    /// delivery trigger all work on the rebuilt table.
    #[tokio::test]
    async fn queue_placement_retirement_conserves_pushes_and_retires_pending_legacy_bundles() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("placement-retire.turso.db"))
            .await
            .unwrap();
        let name = "queue_placement_retirement";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("queue_placement_retirement is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        const S_PEND: &str =
            r#"{"text":"A: queued 1","placements":[{"issue":"cairn://p/prj/1","position":1}]}"#;
        const S_DELIV: &str =
            r#"{"text":"B: queued 2","placements":[{"issue":"cairn://p/prj/2","position":2}]}"#;
        const L_PEND: &str = r#"{"text":"C: queued 3"}"#;
        const L_DELIV: &str = r#"{"text":"D: queued 4"}"#;
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('j1', 'p', 'running', 1, 1), ('j2', 'p', 'running', 1, 1);
             INSERT INTO branch_conflict_episodes(id, project_id, branch, source_head, base_head,
               paths_json, delivery, message_key, reason, created_at)
               VALUES ('e1', 'p', 'b', 'h1', 'h0', '[]', 'queued', 'conflict-episode:e1', 'waiting', 1);
             INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, \"key\",
               created_at, delivered_event_id, fingerprint, retired_at, retirement_reason, generation)
             VALUES ('s-pend', 'j1', '{S_PEND}', 'passive', 'turn', 'queue-placement:thread:t1', 10, NULL, 'fp-s', NULL, NULL, 3),
                    ('s-deliv', 'j1', '{S_DELIV}', 'passive', 'turn', 'queue-placement:thread:t2', 11, 'ev-s', 'fp-sd', NULL, NULL, 2),
                    ('l-pend', 'j2', '{L_PEND}', 'passive', 'turn', 'queue-placement:thread:t1', 12, NULL, 'fp-l', NULL, NULL, 5),
                    ('l-deliv', 'j2', '{L_DELIV}', 'passive', 'turn', 'queue-placement:thread:t2', 13, 'ev-l', 'fp-ld', NULL, NULL, 4),
                    ('r-old', 'j1', 'cairn://p/prj/3', 'wake', 'event', 'review:cairn://p/prj/3', 14, NULL, NULL, 77, 'review_resolved', 1),
                    ('c-conf', 'j1', 'cairn://p/prj/b', 'wake', 'event', 'direct:reconcile:conflict-episode:e1', 15, NULL, NULL, NULL, NULL, 1),
                    ('u-pend', 'j2', 'not json', 'passive', 'turn', 'queue-placement:thread:t3', 16, NULL, 'fp-u', NULL, NULL, 1);"
        ))
        .await
        .unwrap();
        assert!(
            db.execute_script(
                "UPDATE attention_pushes SET retired_at = 1, retirement_reason = 'queue_placement_settled'
                 WHERE id = 's-pend';"
            )
            .await
            .is_err(),
            "the reason is new with this migration"
        );
        let indexes = "SELECT name FROM sqlite_master WHERE type = 'index'
                         AND name LIKE 'idx_attention_pushes_%' ORDER BY name";
        let indexes_before = db.query_all(indexes, (), |row| row.text(0)).await.unwrap();
        let migrated_from = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        let survived = db
            .query_all(
                "SELECT id || '|' || recipient || '|' || content_ref || '|' || wake || '|' ||
                        boundary || '|' || \"key\" || '|' || created_at || '|' ||
                        COALESCE(delivered_event_id, '-') || '|' || COALESCE(fingerprint, '-')
                        || '|' || COALESCE(retirement_reason, '-') || '|' || generation
                   FROM attention_pushes ORDER BY created_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            survived,
            [
                format!("s-pend|j1|{S_PEND}|passive|turn|queue-placement:thread:t1|10|-|fp-s|-|3"),
                format!("s-deliv|j1|{S_DELIV}|passive|turn|queue-placement:thread:t2|11|ev-s|fp-sd|-|2"),
                format!("l-pend|j2|{L_PEND}|passive|turn|queue-placement:thread:t1|12|-|-|queue_placement_settled|5"),
                format!("l-deliv|j2|{L_DELIV}|passive|turn|queue-placement:thread:t2|13|ev-l|fp-ld|-|4"),
                "r-old|j1|cairn://p/prj/3|wake|event|review:cairn://p/prj/3|14|-|-|review_resolved|1".to_string(),
                "c-conf|j1|cairn://p/prj/b|wake|event|direct:reconcile:conflict-episode:e1|15|-|-|-|1".to_string(),
                "u-pend|j2|not json|passive|turn|queue-placement:thread:t3|16|-|fp-u|-|1".to_string(),
            ]
        );
        let retired = db
            .query_all(
                format!(
                    "SELECT id || '|' || CASE WHEN retired_at >= {migrated_from} THEN 'now' ELSE retired_at END
                       FROM attention_pushes WHERE retired_at IS NOT NULL ORDER BY id"
                ),
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(retired, ["l-pend|now", "r-old|77"]);

        assert_eq!(
            db.query_all(indexes, (), |row| row.text(0)).await.unwrap(),
            indexes_before
        );
        assert_eq!(
            indexes_before,
            [
                "idx_attention_pushes_delivered_event",
                "idx_attention_pushes_key",
                "idx_attention_pushes_recipient",
                "idx_attention_pushes_supersede",
            ]
        );
        for (index, column, value, ids) in [
            ("delivered_event", "delivered_event_id", "ev-l", "l-deliv"),
            (
                "key",
                "\"key\"",
                "queue-placement:thread:t1",
                "l-pend,s-pend",
            ),
            ("recipient", "recipient", "j2", "l-deliv,l-pend,u-pend"),
        ] {
            let found = db
                .query_all(
                    format!(
                        "SELECT id FROM attention_pushes INDEXED BY idx_attention_pushes_{index}
                          WHERE {column} = '{value}' ORDER BY id"
                    ),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(found.join(","), ids, "idx_attention_pushes_{index}");
        }
        let push = |id: &str, recipient: &str, key: &str| {
            format!(
                "INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, \"key\", created_at)
                 VALUES ('{id}', '{recipient}', 'x', 'passive', 'turn', '{key}', 20);"
            )
        };
        assert!(
            db.execute_script(push("dup", "j1", "queue-placement:thread:t1"))
                .await
                .is_err(),
            "the pending structured push still holds its supersession slot"
        );
        db.execute_script(push("republish", "j2", "queue-placement:thread:t1"))
            .await
            .unwrap();

        db.execute_script(
            "UPDATE attention_pushes SET retired_at = 30, retirement_reason = 'queue_placement_settled'
             WHERE id = 's-pend';",
        )
        .await
        .unwrap();
        for refused in [
            "UPDATE attention_pushes SET retired_at = 30, retirement_reason = 'bogus' WHERE id = 'u-pend';",
            "UPDATE attention_pushes SET retirement_reason = 'queue_placement_settled' WHERE id = 'u-pend';",
        ] {
            assert!(db.execute_script(refused).await.is_err(), "{refused}");
        }

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger'
                   AND name = 'branch_conflict_episode_consumed' AND tbl_name = 'attention_pushes'"
            )
            .await,
            1
        );
        db.execute_script(
            "UPDATE attention_pushes SET delivered_event_id = 'ev-c' WHERE id = 'c-conf';",
        )
        .await
        .unwrap();
        assert_eq!(
            text(
                &db,
                "SELECT delivery || '|' || COALESCE(reason, '-') FROM branch_conflict_episodes WHERE id = 'e1'"
            )
            .await
            .as_deref(),
            Some("delivered|-")
        );
    }

    /// The `queue_placements_plain_rowid` rebuild keeps every placement with
    /// its `sequence`, the same columns, both UNIQUE constraints and every
    /// index, and leaves the table out of `sqlite_sequence`: a placement
    /// insert neither reads nor writes the row every AUTOINCREMENT table shares.
    #[tokio::test]
    async fn queue_placements_plain_rowid_conserves_placements_and_leaves_sqlite_sequence() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("placement-rowid.turso.db"))
            .await
            .unwrap();
        let name = "queue_placements_plain_rowid";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("queue_placements_plain_rowid is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        // Gapped explicit sequences, every column set or left to its default,
        // two NULL application keys, an archived row and an allocated one.
        db.execute_script(
            "INSERT INTO queue_placements(sequence, id, project_id, owner_key, execution_id,
               membership_id, job_id, generation, status, context_version, scorer, scorer_version,
               reason, application_key, applied_at, created_at, payload, terminal_at, archive_hash)
             VALUES (3, 'p-applied', 'prj', 'thread:t', 'e1', 'm1', 'j1', 2, 'applied', 'v2',
                     'pairwise', 1, 'Ranked by pairwise v1', 'j1:e1', 40, 30, '{\"rank\":2}', NULL, NULL),
                    (7, 'p-archived', 'prj', 'thread:t', 'e1', 'm0', 'j0', 1, 'applied', 'v1',
                     'demand', 1, 'demand', 'demand:e1', 20, 10, '{}', 50, 'hash-1'),
                    (12, 'p-provisional', 'prj', 'thread:t', 'e2', 'm2', 'j2', 0, 'provisional', '',
                     'pairwise', 1, '', NULL, NULL, 60, '{\"forecast\":{}}', NULL, NULL);
             INSERT INTO queue_placements(id) VALUES ('p-defaults');",
        )
        .await
        .unwrap();
        let sequenced = "SELECT COUNT(*) FROM sqlite_sequence WHERE name = 'queue_placements'";
        assert_eq!(count(&db, sequenced).await, 1, "AUTOINCREMENT before");

        let rows = "SELECT json_array(sequence, id, project_id, owner_key, execution_id,
                      membership_id, job_id, generation, status, context_version, scorer,
                      scorer_version, reason, application_key, applied_at, created_at, payload,
                      terminal_at, archive_hash)
                      FROM queue_placements ORDER BY sequence";
        let columns = "SELECT json_array(cid, name, type, \"notnull\", dflt_value, pk)
                         FROM pragma_table_info('queue_placements') ORDER BY cid";
        let indexes = "SELECT name || '|' || COALESCE(sql, '-') FROM sqlite_master
                         WHERE type = 'index' AND tbl_name = 'queue_placements' ORDER BY name";
        let triggers = "SELECT COUNT(*) FROM sqlite_master
                          WHERE type = 'trigger' AND tbl_name = 'queue_placements'";
        let all = |sql: &'static str| {
            let db = &db;
            async move { db.query_all(sql, (), |row| row.text(0)).await.unwrap() }
        };
        let (rows_before, columns_before, indexes_before) =
            (all(rows).await, all(columns).await, all(indexes).await);
        assert_eq!(rows_before.len(), 4);
        assert_eq!(count(&db, triggers).await, 0);

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        assert_eq!(
            all(rows).await,
            rows_before,
            "every row and sequence survives"
        );
        assert_eq!(all(columns).await, columns_before, "same columns");
        assert_eq!(all(indexes).await, indexes_before, "same indexes");
        assert_eq!(count(&db, triggers).await, 0);
        assert_eq!(
            indexes_before
                .iter()
                .filter(|index| index.starts_with("idx_"))
                .count(),
            7,
            "{indexes_before:?}"
        );
        let table_sql = text(
            &db,
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'queue_placements'",
        )
        .await
        .unwrap();
        assert!(
            !table_sql.to_uppercase().contains("AUTOINCREMENT"),
            "{table_sql}"
        );
        assert_eq!(
            count(&db, sequenced).await,
            0,
            "the rebuild leaves no counter"
        );

        for duplicate in [
            "INSERT INTO queue_placements(id) VALUES ('p-applied')",
            "INSERT INTO queue_placements(id, application_key) VALUES ('p-dup-key', 'j1:e1')",
        ] {
            assert!(db.execute_script(duplicate).await.is_err(), "{duplicate}");
        }
        db.execute_script(
            "INSERT INTO queue_placements(id) VALUES ('p-new');
             INSERT OR IGNORE INTO queue_placements(id) VALUES ('p-new');",
        )
        .await
        .unwrap();
        assert_eq!(
            count(
                &db,
                "SELECT (SELECT sequence FROM queue_placements WHERE id = 'p-new')
                      > (SELECT MAX(sequence) FROM queue_placements WHERE id <> 'p-new')"
            )
            .await,
            1,
            "a new placement sorts after every surviving one"
        );
        assert_eq!(count(&db, sequenced).await, 0, "inserts take no counter");
        for (index, sql, ids) in [
            (
                "job",
                "WHERE job_id = 'j1' AND status = 'applied'",
                "p-applied",
            ),
            (
                "membership",
                "WHERE execution_id = 'e1'",
                "p-applied,p-archived",
            ),
            (
                "archive",
                "WHERE terminal_at IS NULL AND archive_hash IS NULL AND id LIKE 'p-%'",
                "p-applied,p-defaults,p-new,p-provisional",
            ),
        ] {
            let found = db
                .query_all(
                    format!(
                        "SELECT id FROM queue_placements INDEXED BY idx_queue_placements_{index}
                           {sql} ORDER BY id"
                    ),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(found.join(","), ids, "idx_queue_placements_{index}");
        }
    }
}

/// cairn/7751: the production store recorded 0455 as applied while its three
/// publications triggers still carried 0438's text.
#[cfg(test)]
mod publication_triggers_migration_tests {
    use super::*;
    use crate::storage::{
        migrated_test_db, run_integrity_sweep, IntegritySweepOutcome, LocalDb, MigrationRunner,
        RowExt,
    };

    const REDEFINED_BY_0455: [&str; 3] = [
        "publications_identity_immutable",
        "publication_legs_shadow_never_uploads_insert",
        "publication_legs_shadow_never_uploads_update",
    ];

    /// The three triggers as 0438 wrote them, which is what production still
    /// recorded on 11-27.
    const TRIGGERS_AS_0438_WROTE_THEM: &str = "
        DROP TRIGGER publications_identity_immutable;
        DROP TRIGGER publication_legs_shadow_never_uploads_insert;
        DROP TRIGGER publication_legs_shadow_never_uploads_update;
        CREATE TRIGGER publications_identity_immutable
        BEFORE UPDATE OF id, project_id, kind, trigger, requested_by, force_targets_json, tool, mode, created_at
        ON publications
        BEGIN
            SELECT RAISE(ABORT, 'a publication''s identity is immutable');
        END;
        CREATE TRIGGER publication_legs_shadow_never_uploads_insert
        BEFORE INSERT ON publication_legs
        WHEN NEW.artifact_location IS NOT NULL
            AND (SELECT mode FROM publications WHERE id = NEW.publication_id) = 'shadow'
        BEGIN
            SELECT RAISE(ABORT, 'a shadow publication never uploads');
        END;
        CREATE TRIGGER publication_legs_shadow_never_uploads_update
        BEFORE UPDATE OF artifact_location ON publication_legs
        WHEN NEW.artifact_location IS NOT NULL
            AND (SELECT mode FROM publications WHERE id = NEW.publication_id) = 'shadow'
        BEGIN
            SELECT RAISE(ABORT, 'a shadow publication never uploads');
        END;";

    async fn trigger_sql(db: &LocalDb, name: &'static str) -> Vec<String> {
        db.query_all(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1 ORDER BY rowid",
            (name,),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn the_0455_publication_triggers_replace_the_0438_text() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.keep().join("publication-triggers.db"))
            .await
            .unwrap();
        let at = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "publication_triggers_reasserted")
            .expect("the reassertion is registered");
        MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(TRIGGERS_AS_0438_WROTE_THEM)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO publications(id, project_id, kind, trigger, mode, state, created_at)
             VALUES ('p', 'prj', 'executor', 'merge', 'live', 'running', 1)",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
            .run(&db)
            .await
            .unwrap();

        let fresh = migrated_test_db("publication-triggers-fresh").await;
        for name in REDEFINED_BY_0455 {
            let created = trigger_sql(&fresh, name).await;
            assert_eq!(created.len(), 1, "a fresh chain records {name} once");
            assert_eq!(
                trigger_sql(&db, name).await,
                created,
                "{name} is recorded once, with the text a fresh chain gives it"
            );
        }
        let refused = db
            .execute(
                "UPDATE publications SET live_targets_json = '[\"x\"]' WHERE id = 'p'",
                (),
            )
            .await
            .expect_err("live_targets_json is part of a publication's identity");
        assert!(
            refused.to_string().contains("identity is immutable"),
            "{refused}"
        );
        let refused = db
            .execute(
                "INSERT INTO publication_legs(publication_id, target, leg, seq, builder_kind, state, mode, artifact_location)
                 VALUES ('p', 't', 'publish', 1, 'fleet', 'running', 'shadow', 's3://bucket/key')",
                (),
            )
            .await
            .expect_err("a shadow leg of a live publication uploads nothing");
        assert!(
            refused.to_string().contains("a shadow leg never uploads"),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn the_integrity_sweep_reports_a_trigger_the_chain_would_not_create() {
        let db = migrated_test_db("stale-trigger-sweep").await;
        db.execute_script(TRIGGERS_AS_0438_WROTE_THEM)
            .await
            .unwrap();
        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = NULL WHERE id = 1",
            (),
        )
        .await
        .unwrap();

        let IntegritySweepOutcome::SchemaDrift(findings) = run_integrity_sweep(&db).await.unwrap()
        else {
            panic!("a stale trigger is schema drift");
        };
        assert_eq!(findings.len(), REDEFINED_BY_0455.len(), "{findings:#?}");
        for name in REDEFINED_BY_0455 {
            assert!(
                findings
                    .iter()
                    .any(|finding| finding.starts_with(&format!("trigger {name} is stale: "))),
                "{name} is reported: {findings:#?}"
            );
        }
    }

    /// The repair narrows exactly the one installed suffix that named its
    /// run's opening boundary, leaves every other row alone, and leaves
    /// installed metadata immutable afterwards.
    #[tokio::test]
    async fn reseed_boundary_edit_repair_narrows_only_its_row() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("reseed-boundary.turso.db"))
            .await
            .unwrap();
        let name = "repair_reseed_boundary_edit";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .unwrap();
        MigrationRunner::new(before).run(&db).await.unwrap();
        const MESSAGE: &str = "f60b06d8-1a92-4935-bd30-d7a1990f2811";
        const BOUNDARY: &str = "5682dcf0-b018-493f-8adc-54bfd090ea8a";
        let bad_suffix = format!("[\"{MESSAGE}\",\"{BOUNDARY}\"]");
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j','p','running',1,1);",
        )
        .await
        .unwrap();
        for (id, key, revision, suffix) in [
            (
                "aadb8909-f0bb-4319-86a1-3125f58f0e64",
                "k1",
                1,
                bad_suffix.as_str(),
            ),
            ("other", "k2", 2, bad_suffix.as_str()),
        ] {
            db.execute(
                "INSERT INTO message_replacements
                 (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
                  target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
                  cut_event_id,cut_item_ordinal,abandoned_event_ids,continuation,stage,new_session_id,
                  new_turn_id,new_run_id,replacement_event_id,installed_revision,created_at)
                 VALUES (?1,'j',?2,'{}',0,0,'delivery',0,'turn','s','{}',?3,0,?4,'{}','installed',
                         ?2,?2,?2,?2,?5,1)",
                crate::turso::params![id, key, MESSAGE, suffix, revision],
            )
            .await
            .unwrap();
        }
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        let suffixes = db
            .query_all(
                "SELECT id, abandoned_event_ids FROM message_replacements ORDER BY installed_revision",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            suffixes,
            vec![
                (
                    "aadb8909-f0bb-4319-86a1-3125f58f0e64".to_string(),
                    format!("[\"{MESSAGE}\"]")
                ),
                ("other".to_string(), bad_suffix.clone()),
            ]
        );
        let refused = db
            .execute(
                "UPDATE message_replacements SET abandoned_event_ids = '[]'
                 WHERE id = 'aadb8909-f0bb-4319-86a1-3125f58f0e64'",
                (),
            )
            .await
            .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("replacement terminal metadata is immutable"),
            "{refused}"
        );
    }
}
