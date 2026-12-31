pub mod lanes;
pub mod plan;
pub mod waiting;
pub mod wording;
#[cfg(test)]
mod wording_tests;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::executor_protocol::CellRequest;
use cairn_config::project_settings::{CheckCommand, CheckWhen, ChecksContract};
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::jj::{
    logical_changed_files, logical_tree_hash, tree_entries, GraphFileChange, JjEnv,
};
use cairn_core_base::storage::LocalDb;
use cairn_fleet::check_declaration::ContentTransport;
use cairn_fleet::placement_state::clock_utc;

use crate::board::{WaveProgress, WaveStage};
use crate::cache::{
    get_check_result, list_latest_passing_check_results_for_job, CheckResultCacheEntry,
    CheckReuseScope,
};
use crate::check_identity::{
    check_platform_identity, check_toolchain_identity, is_base_relative,
    needs_executor_base_content, ChangeBasis, CheckChange,
};
use crate::failure::{CheckExecResult, CheckExecutionFailure, SubstrateFailureShape};
use crate::inputs::{
    any_check_declares_inputs, InputSelector, ResolvedInputs, TreeBlobs, TreeSnapshot,
};
use crate::lint_baseline::InTreeContract;
use crate::render::{describe_ms, unix_time_ms_for_checks};
use crate::run::batch::PlannedCheckBatchOutcome;
use crate::run::content::{check_transport, executor_base_content_bundle, key_base_entries};
use crate::run::lane_claims::{ClaimedElsewhere, LaneKey, WaveClaims};
use crate::run::observation::needs_execution;
use crate::selection::{
    applicable_write_checks, baseline_delta_changed_files, plan_checks, replan_one_check, CheckPlan,
};
use waiting::*;
use wording::*;
