pub mod lane;
pub mod range;
pub mod settlement;
#[cfg(test)]
mod settlement_tests;
pub mod wake;
pub mod wording;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_config::project_settings::{CheckCommand, CheckPolicy, CheckWhen, UnsupportedCheck};
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::jj::{logical_changed_files, logical_tree_hash};
use cairn_core_base::storage::{LocalDb, RowExt};

use crate::base_attribution::{BaseAttribution, JobCoords};
use crate::board::{LaneProgress, ReviewDurabilityError};
use crate::cache::{head_verdicts, BuildInputHashes, CheckResultCacheEntry, HeadVerdictKeys};
use crate::check_evidence::{reconcile_evidence, EvidenceInputs, EvidenceReconciliation};
use crate::check_identity::{
    check_input_hashes_under_semantics, whole_suite_input_hashes, ChangeBasis,
};
use crate::check_parsers::{
    anchored_tail, extract_running_tests, format_failure_excerpt, format_failure_names,
    is_test_runner_parser, join_failure_names, report_excerpt, ParsedCheckResult, VerdictFacts,
};
use crate::contract::CommitChecksContract;
use crate::failure::CheckFailureKind;
use crate::inputs::{any_check_declares_inputs, ResolvedInputs, TreeBlobs, TreeSnapshot};
use crate::lint_baseline::InTreeContract;
use crate::platform_gaps::{notice_lines, LaneVerdict, PlatformGap};
use crate::render::{failed_annotation, format_check_duration, join_capped};
use crate::selection::plan_checks;
use crate::verdict::*;
use lane::*;
use wording::*;
