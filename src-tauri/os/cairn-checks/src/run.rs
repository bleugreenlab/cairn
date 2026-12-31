mod attempt;
pub mod batch;
pub mod content;
#[cfg(test)]
mod content_tests;
pub mod delivery;
pub mod execute;
pub mod impact_slice;
pub mod lane_claims;
pub mod merge;
pub mod observation;
pub mod placement;
pub mod refs;
pub mod result;
#[cfg(test)]
mod result_tests;
pub mod review_tree;
pub mod runner;
pub mod snapshot;
pub mod submit;
pub mod unrun;
pub mod verdict_request;
pub mod wire;
#[cfg(test)]
mod wire_tests;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, ExecutorSelector, MutationPolicy, PlacementMobility,
    RepositoryLocator,
};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_config::project_settings::{CheckCommand, CheckResourceClass, ChecksContract};
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::jj::{read_blobs, GraphFileChange, JjEnv};
use cairn_core_base::run_context::RunContext;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_fleet::check_declaration::{
    ContentTransport, BASE_CONTENT_CONTENT_ENV, CHANGED_FILES_CONTENT_ENV,
};
use cairn_platform::stack::off_frame;

use crate::board::{CheckPhaseStatus, CheckStatusBoard, CheckStatusEntry};
use crate::cache::{
    check_reuse_decision, claim_check_execution, claim_infra_escalation, get_check_result,
    get_reusable_check_result, infra_suppression_scope, record_cached_check_observation,
    record_fresh_check_observation, reusable_verdict_for_plan, store_check_result,
    CachedCheckObservationWrite, CheckExecutionClaim, CheckResultCacheWrite, CheckReuseDecision,
    CheckTestResultRow, FreshCheckObservationWrite, InfraScopes, ReusableCheckLookup,
    SuppressedCheck,
};
use crate::check_identity::{
    check_platform_identity, check_toolchain_identity, executor_base_content_paths,
    executor_wire_policy, needs_executor_base_content, transport_for_check, transport_paths,
    ChangeBasis, EXECUTOR_WIRE_POLICY_FILE,
};
use crate::check_parsers::{is_lint_parser, parse_check_output, ParsedCheckResult};
use crate::check_placement::{
    configuration_error, unknown_executor_name_warning, unmet_placement, CheckMachine, ObservedOn,
};
use crate::contract::{
    CheckCapture, CommitChecksContract, CommitChecksContractError, ManualCheckNoVerdict,
    NO_VERDICT_SUPPRESSED,
};
use crate::failure::{
    append_sandbox_denial_evidence, append_tracked_modification_evidence,
    attach_executor_provenance, cancelled_check, classified_output_excerpt, classify_check_failure,
    fail_unapplied_fix, failure_cause_and_evidence, infra_repair_domain,
    infrastructure_failure_log_line, nested_sandbox_lane, stopped_command_failure,
    substrate_failure_kind, tail, CapacityRetry, CheckExecResult, CheckExecutionFailure,
    CheckFailureKind, FailureClassification, SubstrateFailure, SubstrateFailureShape,
    OUTPUT_TAIL_CHARS,
};
use crate::host::{BuildServiceReport, ChecksHost, Host, ReviewCompile};
use crate::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};
use crate::outcome::CheckOutcome;
use crate::render::{
    board_entry, check_dispatch, narrate_dispatch, summary_annotation, suppressed_check_message,
    unix_time_ms_for_checks, GroupWait,
};
use crate::selection::{
    applicable_combined_tree_gate_checks, effective_verdict_environment_hash,
    key_review_tree_plans, observed_verdict_environment_hash, resolve_check_timeout_ms,
    retain_gating_platform_plans, CheckPlan, CheckScope, DEFAULT_REVIEW_CHECK_TIMEOUT_MS,
};
use batch::*;
use content::*;
use delivery::*;
use execute::uncached_retry_command;
use merge::*;
use observation::*;
use placement::*;
use refs::*;
use result::*;
use runner::*;
use snapshot::*;
use submit::*;
use unrun::*;
use wire::{
    batch_placement_mobility, build_check_batch_wire, build_review_check_request,
    declared_check_reservation, CheckResourceIdentityInput, ReviewCheckWireInput,
};
