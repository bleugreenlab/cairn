use crate::check_parsers::CheckPhases;
use cairn_config::project_source::ConfigRevision;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckTestResultRow {
    pub test_id: String,
    pub status: String,
    pub duration_ms: Option<i64>,
    pub attempt_count: Option<i64>,
    pub failure_excerpt: Option<String>,
    pub skip_reason: Option<String>,
    pub declaration_source: Option<String>,
    pub flaky: bool,
    pub started_offset_ms: Option<i64>,
    pub duration_approximate: bool,
}

impl CheckTestResultRow {
    pub fn is_plain_pass(&self) -> bool {
        cairn_db::storage::check_passes::is_plain_pass(
            &self.status,
            self.attempt_count,
            self.flaky,
            self.failure_excerpt.as_deref(),
            self.skip_reason.as_deref(),
            self.declaration_source.as_deref(),
        )
    }

    pub fn plain_pass(test_id: String, duration_ms: Option<i64>) -> Self {
        Self {
            test_id,
            status: "passed".to_string(),
            duration_approximate: duration_ms.is_some(),
            duration_ms,
            attempt_count: None,
            failure_excerpt: None,
            skip_reason: None,
            declaration_source: None,
            flaky: false,
            started_offset_ms: None,
        }
    }

    pub(super) fn as_stored(&self) -> Self {
        use cairn_db::storage::check_passes::{bucket_duration_ms, duration_bucket};
        if self.is_plain_pass() {
            Self::plain_pass(
                self.test_id.clone(),
                bucket_duration_ms(duration_bucket(self.duration_ms)),
            )
        } else {
            self.clone()
        }
    }
}

impl From<&crate::check_parsers::CheckTestResult> for CheckTestResultRow {
    fn from(test: &crate::check_parsers::CheckTestResult) -> Self {
        Self {
            test_id: test.id.clone(),
            status: test.status.clone(),
            duration_ms: test.duration_ms.map(|value| value as i64),
            attempt_count: Some(test.attempts as i64),
            failure_excerpt: test.failure_message.clone(),
            skip_reason: test.skip_reason.clone(),
            declaration_source: test.skip_declaration_source.clone(),
            flaky: test.flaky,
            started_offset_ms: test
                .started_offset_ms
                .and_then(|offset| i64::try_from(offset).ok()),
            duration_approximate: false,
        }
    }
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct SealedCheckCoordinate {
    evaluated_commit: String,
    governing_revision: ConfigRevision,
    tree_hash: String,
    input_hash: String,
}

impl SealedCheckCoordinate {
    pub fn new(
        evaluated_commit: impl Into<String>,
        governing_revision: ConfigRevision,
        tree_hash: impl Into<String>,
        input_hash: impl Into<String>,
    ) -> Self {
        Self {
            evaluated_commit: evaluated_commit.into(),
            governing_revision,
            tree_hash: tree_hash.into(),
            input_hash: input_hash.into(),
        }
    }

    pub(super) fn matches(&self, observation: &FreshCheckObservationWrite) -> bool {
        self.evaluated_commit == observation.commit_sha
            && self.governing_revision == observation.governing_revision
            && self.tree_hash == observation.tree_hash
            && self.input_hash == observation.input_hash
    }

    pub fn evaluated_commit(&self) -> &str {
        &self.evaluated_commit
    }
    pub fn governing_revision(&self) -> &ConfigRevision {
        &self.governing_revision
    }
    pub fn tree_hash(&self) -> &str {
        &self.tree_hash
    }
    pub fn input_hash(&self) -> &str {
        &self.input_hash
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckAuditFindingRow {
    pub finding_id: String,
    pub status: String,
    pub rule: String,
    pub table_name: String,
    pub file: String,
    pub statement: String,
    pub issue: Option<String>,
    pub known_shape: Option<String>,
    pub excerpt: Option<String>,
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct FreshCheckObservationWrite {
    pub manual_handle: Option<String>,
    pub publication_id: Option<String>,
    pub sealed_coordinate: SealedCheckCoordinate,
    pub id: String,
    pub public_handle: String,
    pub project_id: String,
    pub commit_sha: String,
    pub governing_revision: ConfigRevision,
    pub tree_hash: String,
    pub check_name: String,
    pub input_hash: String,
    pub environment_fingerprint: String,
    pub verdict_platform: Option<String>,
    pub verdict_arch: Option<String>,
    pub verdict_environment_hash: Option<String>,
    pub exit_code: i32,
    pub verdict: String,
    pub failure_kind: Option<String>,
    pub complete: bool,
    pub reusable: bool,
    pub non_reusable_reason: Option<String>,
    pub parser_version: i64,
    pub result_schema_version: i64,
    pub ran_at: i64,
    pub duration_ms: i64,
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub cadence: String,
    pub executor_id: Option<String>,
    pub executor_device_id: Option<String>,
    pub executor_connection_generation: Option<i64>,
    pub executor_cell_id: Option<String>,
    pub executor_lease_epoch: Option<i64>,
    pub executor_started_at_unix_ms: Option<i64>,
    pub executor_finished_at_unix_ms: Option<i64>,
    pub runner_build_id: Option<String>,
    pub check_semantics_id: Option<String>,
    pub toolchain_fingerprint: Option<String>,
    pub output_tail: String,
    pub target_results_json: Option<String>,
    pub selection: Option<String>,
    pub deferred_count: i64,
    pub plan_audit_state: Option<String>,
    pub plan_audit_note: Option<String>,
    pub audit_findings: Vec<CheckAuditFindingRow>,
    pub phases: Option<CheckPhases>,
    pub execution_warmth: Option<String>,
    pub cell_origin: Option<ObservedCellOrigin>,
    pub build_jobs: Option<cairn_common::executor_protocol::BuildJobs>,
    pub tests: Vec<CheckTestResultRow>,
    pub infra_reset_scopes: Vec<String>,
    pub failure_signature: Option<String>,
    pub compile_diagnostic_json: Option<String>,
    pub placement_facts: Option<String>,
    pub substrate_shape: Option<String>,
    pub nested_sandbox_lane: Option<String>,
    pub executor_protocol_version: Option<i64>,
}

impl FreshCheckObservationWrite {
    pub(super) fn stored_rows(&self) -> Vec<&CheckTestResultRow> {
        let mut held = std::collections::HashSet::new();
        self.tests
            .iter()
            .filter(|test| held.insert((test.status == "deferred", test.test_id.as_str())))
            .collect()
    }

    fn stored_counts(&self) -> ObservationTestCounts {
        let mut counts = ObservationTestCounts::default();
        for test in self.stored_rows() {
            match test.status.as_str() {
                "passed" => counts.passed += 1,
                "failed" => counts.failed += 1,
                "skipped" => {
                    counts.skipped += 1;
                    counts.self_skipped += usize::from(test.skip_reason.is_some());
                }
                "deferred" => counts.deferred += 1,
                _ => {}
            }
        }
        counts
    }

    pub(super) fn claiming_only_what_its_rows_carry(mut self, compact: Option<&str>) -> Self {
        use crate::check_evidence::{reconcile_evidence, EvidenceInputs};
        if !(self.complete || self.reusable) {
            return self;
        }
        let parsed = compact.and_then(|json| serde_json::from_str(json).ok());
        let stored = self.stored_counts();
        let evidence = reconcile_evidence(EvidenceInputs {
            parsed: parsed.as_ref(),
            failure_kind: self.failure_kind.as_deref(),
            expects_enumeration: None,
            persisted: Some(&stored),
            reused_from: None,
            retained_tally_mismatch: None,
        });
        if evidence.class.revokes_authority() {
            if self.reusable || self.non_reusable_reason.is_none() {
                let gap = evidence
                    .findings
                    .first()
                    .map(|finding| format!(": {finding}"))
                    .unwrap_or_default();
                self.non_reusable_reason =
                    Some(format!("evidence is {}{gap}", evidence.class.label()));
            }
            self.complete = false;
            self.reusable = false;
        }
        self
    }
}

#[derive(Debug, Clone)]
pub struct CachedCheckObservationWrite {
    pub manual_handle: Option<String>,
    pub project_id: String,
    pub commit_sha: String,
    pub governing_revision: ConfigRevision,
    pub tree_hash: String,
    pub check_name: String,
    pub input_hash: String,
    pub environment_fingerprint: String,
    pub result_schema_version: i64,
    pub source_observation_id: String,
    pub evaluated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckResultObservationProjection {
    pub disposition: String,
    pub defined_by_commit_sha: Option<String>,
    pub source_defined_by_commit_sha: Option<String>,
    pub governing_revision: Option<ConfigRevision>,
    pub source_governing_revision: Option<ConfigRevision>,
    pub evaluated_tree_hash: String,
    pub evaluated_input_hash: String,
    pub evaluated_at: i64,
    pub observation_id: String,
    pub project_id: String,
    pub source_commit_sha: String,
    pub source_tree_hash: String,
    pub check_name: String,
    pub source_input_hash: String,
    pub environment_fingerprint: String,
    pub exit_code: i32,
    pub verdict: String,
    pub failure_kind: Option<String>,
    pub complete: bool,
    pub reusable: bool,
    pub non_reusable_reason: Option<String>,
    pub parser_version: i64,
    pub result_schema_version: i64,
    pub ran_at: i64,
    pub duration_ms: i64,
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub cadence: String,
    pub executor_id: Option<String>,
    pub executor_device_id: Option<String>,
    pub executor_connection_generation: Option<i64>,
    pub executor_cell_id: Option<String>,
    pub executor_lease_epoch: Option<i64>,
    pub executor_started_at_unix_ms: Option<i64>,
    pub executor_finished_at_unix_ms: Option<i64>,
    pub runner_build_id: Option<String>,
    pub toolchain_fingerprint: Option<String>,
    pub verdict_platform: Option<String>,
    pub verdict_arch: Option<String>,
    pub output_tail: String,
    pub selection: Option<String>,
    pub deferred_count: i64,
    pub phases: Option<CheckPhases>,
    pub execution_warmth: Option<String>,
    pub cell_origin: Option<ObservedCellOrigin>,
    pub build_jobs: Option<cairn_common::executor_protocol::BuildJobs>,
    pub nested_sandbox_lane: Option<String>,
    pub executor_protocol_version: Option<i64>,
    pub tests: Vec<CheckTestResultRow>,
    pub persisted_counts: ObservationTestCounts,
    pub verdict_result: Option<crate::check_parsers::ParsedCheckResult>,
    pub number: Option<u64>,
    pub plan_audit_state: Option<String>,
    pub plan_audit_note: Option<String>,
    pub audit_findings: Vec<CheckAuditFindingRow>,
    pub audit_reported: usize,
    pub test_total: usize,
    pub test_offset: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ObservationTestCounts {
    pub passed: usize,
    pub failed: usize,
    pub skipped: usize,
    pub deferred: usize,
    pub self_skipped: usize,
}

impl ObservationTestCounts {
    pub fn total(&self) -> usize {
        self.passed + self.failed + self.skipped + self.deferred
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedCellOrigin {
    pub kind: String,
    pub distance_files: Option<i64>,
    pub distance_crates: Option<i64>,
    pub class_age_ms: Option<i64>,
}

impl ObservedCellOrigin {
    pub fn from_executor(origin: &cairn_common::executor_protocol::CellOrigin) -> Self {
        use cairn_common::executor_protocol::{CellProvenance, CellSeed};
        let (kind, distance) = match &origin.provenance {
            CellProvenance::Seeded {
                seed: CellSeed::Clone { distance, .. },
            } => ("clone", distance.as_ref()),
            CellProvenance::Seeded {
                seed: CellSeed::Catalog { .. },
            } => ("catalog", None),
            CellProvenance::Seeded {
                seed: CellSeed::Cold,
            } => ("cold", None),
            CellProvenance::Reused { distance } => ("reused", distance.as_ref()),
        };
        Self {
            kind: kind.to_string(),
            distance_files: distance.map(|distance| i64::from(distance.files)),
            distance_crates: distance.map(|distance| i64::from(distance.crates)),
            class_age_ms: origin.class_age_ms.and_then(|age| i64::try_from(age).ok()),
        }
    }
}
