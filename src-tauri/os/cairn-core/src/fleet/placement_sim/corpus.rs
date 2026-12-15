//! Allow-listed, split-local inputs to the placement simulator.
use super::super::runner_events::RunnerEventKind;
use cairn_common::executor_protocol::{
    CellCommandClass, LearnedResourceEstimate, MachineRole, PlacementMobility, PlacementWorkClass,
    ResourceReservation,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub const SCHEMA_VERSION: u32 = 1;
/// Conservative deployment boundary: 2026-12-07T06:13:00Z.
pub const SEAT_MODEL_CUTOFF_UNIX_MS: u64 = 1_796_623_980_000;
/// Explicitly invented epoch for synthetic fixtures, never recorded journal evidence.
pub const SYNTHETIC_PRE_SEAT_EPOCH_UNIX_MS: u64 = QUEUED_AT_EPOCH_FLOOR_UNIX_MS;
/// Corpus domain begins 2025-01-01T00:00:00Z; smaller values are not accepted as absolute times.
pub const QUEUED_AT_EPOCH_FLOOR_UNIX_MS: u64 = 1_735_689_600_000;
/// The purge separating the last tuning outcome from the first heldout region.
pub const PURGE_GAP_MS: u64 = 3_600_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SeatModel {
    #[serde(rename = "pre-1502")]
    Pre1502,
}

/// Joined durable request origin, not arrival-time subscription or resolved seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestOrigin {
    RequestOriginRequestedCadence,
    RequestOriginOrdinary,
    RequestOriginMainCadence,
    JoinedOriginIncomplete,
    JoinedOriginConflict,
    NoJoin,
}
impl RequestOrigin {
    pub fn from_cadence(cadence: Option<&str>) -> Self {
        match cadence {
            Some("requested") => Self::RequestOriginRequestedCadence,
            Some("write" | "handoff" | "carried") => Self::RequestOriginOrdinary,
            Some("main_cadence") => Self::RequestOriginMainCadence,
            _ => Self::JoinedOriginIncomplete,
        }
    }
    pub fn of_joined(categories: impl IntoIterator<Item = Self>) -> Self {
        let mut result = None;
        for category in categories {
            if result.is_some_and(|previous| previous != category) {
                return Self::JoinedOriginConflict;
            }
            result = Some(category);
        }
        result.unwrap_or(Self::NoJoin)
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestOriginCounts {
    pub request_origin_requested_cadence: u64,
    pub request_origin_ordinary: u64,
    pub request_origin_main_cadence: u64,
    pub joined_origin_incomplete: u64,
    pub joined_origin_conflict: u64,
    pub no_join: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Split {
    Tuning,
    Heldout,
}

/// Replay preserves recorded sizing rather than reconstructing per-machine resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SizingEra {
    #[serde(rename = "pre-8490")]
    Pre8490,
}
/// How `Arrival::admission_kind` was derived. Required, with no default and no other variant: a
/// corpus written under any other derivation fails to load.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdmissionModel {
    /// `admission_kind_of_attempt` over the journal's persisted `attempt_id`, constant across an
    /// entry's rows: the residency-acquire sentinel is `Residency`, every other non-empty id is
    /// `Command`. The raw id is never stored.
    #[serde(rename = "attempt-sentinel-v1")]
    AttemptSentinelV1,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorpusHeader {
    pub corpus_id: String,
    pub schema_version: u32,
    pub sizing_era: SizingEra,
    pub seat_model: SeatModel,
    /// The extracting build's `EXECUTOR_PROTOCOL_VERSION`, not a measured journal-writer version.
    /// No preflight binds those builds. Recorded versions above this basis are refused by
    /// `protocol_era`; per-runner journaling is needed to establish the writer's actual protocol.
    /// Required, with no default.
    pub peer_protocol_basis: u32,
    /// Required, with no default.
    pub admission_model: AdmissionModel,
    pub split: Split,
    pub flags: Vec<Derivation>,
    pub command_class_coverage: Coverage,
    #[serde(default)]
    pub exclusions: Exclusions,
    pub evidence_coverage: EvidenceCoverage,
    pub hard_key_input_coverage: EvidenceCoverage,
    pub release_policy: ReleasePolicy,
    /// Every registered runner-event kind and its rows observed inside this split. Required, with
    /// no default: zero is an observation.
    pub runner_events: RunnerEventCoverage,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Coverage {
    pub check_arrivals: u64,
    pub classified_checks: u64,
}
impl Coverage {
    pub fn ratio(&self) -> f64 {
        if self.check_arrivals == 0 {
            0.0
        } else {
            self.classified_checks as f64 / self.check_arrivals as f64
        }
    }
    pub fn require_freeze_coverage(&self) -> Result<(), String> {
        if self.ratio() < 0.8 {
            Err(format!(
                "command-class coverage {:.3} is below 0.8",
                self.ratio()
            ))
        } else {
            Ok(())
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Derivation {
    WorkClass,
    WaitingSince,
    CommandClass,
    CommandClassUnknown,
    PeerFeatures,
    CapacitySnapshotAtExtraction,
    StandingResidentsZero,
    MissingWarmthEvidence,
    ProcessEvidenceAbsent,
    HardKeyInputAbsent,
    SyntheticQueuedAt,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Machine {
    pub id: String,
    pub os: String,
    pub arch: String,
    pub role: MachineRole,
    pub cores: u32,
    pub concurrency_limit: u32,
    pub total_memory_bytes: u64,
    pub memory_budget_bytes: u64,
    pub compile_slots: u32,
    pub toolchains: Vec<String>,
    pub disk_free_bytes: u64,
    pub peer_protocol_version: u32,
    pub colocated: bool,
    pub derived: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostMemoryGroup {
    pub members: BTreeSet<String>,
    pub this_runner_is_admission_authority: bool,
    pub ceiling_bytes: u64,
    pub unmatched_owned_bytes: u64,
    pub basis: HostMemoryGroupBasis,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostMemoryGroupBasis {
    CaptureSnapshot,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureSnapshot {
    pub machines: Vec<Machine>,
    pub host_memory_groups: BTreeMap<String, HostMemoryGroup>,
    pub first_post_base_journal_at_ms: Option<u64>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MachinesRecord {
    machines: Vec<Machine>,
    host_memory_groups: BTreeMap<String, HostMemoryGroup>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selector {
    #[serde(default)]
    pub name_token: Option<String>,
    pub machine: Option<String>,
    pub os: Option<String>,
    pub required_toolchains: Vec<String>,
}
/// Requested intent, not effective scope: default can execute a partial or whole suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RequestedSelectionProvenance {
    Default,
    Full,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Arrival {
    pub id: String,
    pub at_ms: u64,
    /// Recorded journal created_at, retained unchanged across trace rebasing.
    pub queued_at_unix_ms: u64,
    pub request_origin: RequestOrigin,
    pub waiting_since_ms: u64,
    pub horizon_ms: u64,
    pub reserve_from_ms: u64,
    pub sequence: u64,
    pub priority: CellPriority,
    pub work_class: PlacementWorkClass,
    pub command_class: CellCommandClass,
    /// Under the header's `AdmissionModel`; required, with no default.
    pub admission_kind: CellAdmissionKind,
    /// Requested intent, not proof of the targets actually executed; absent without a request join.
    #[serde(rename = "requestedSelection")]
    pub requested_selection: Option<RequestedSelectionProvenance>,
    pub mobility: PlacementMobility,
    pub reservation: ResourceReservation,
    pub learned_estimate: Option<LearnedResourceEstimate>,
    pub(in crate::fleet) process_evidence_by_machine:
        BTreeMap<String, super::super::resource_profiles::ProcessEvidence>,
    pub(in crate::fleet) hard_key_facts_by_machine:
        BTreeMap<String, super::super::placement_facts::HardKeyFacts>,
    pub standing: bool,
    pub project: String,
    pub repository: String,
    pub affinity: Option<String>,
    pub selector: Option<Selector>,
    pub pinned_machine: Option<String>,
    pub home_machine: Option<String>,
    /// Feature names exactly as the journal recorded them, read only through the corpus's
    /// `PeerProtocolEra`: a name retired since capture stays in the bytes unchanged.
    pub required_peer_features: Vec<String>,
    pub verdict_platforms: Vec<String>,
    pub historical_machine: Option<String>,
    pub observed_duration_ms: Option<u64>,
    pub historical_warm: bool,
    pub withdrawal_ms: Option<u64>,
    pub flags: Vec<Derivation>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitialRunning {
    pub arrival: Arrival,
    pub machine: String,
    pub remaining_ms: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MachineEventKind {
    Attach,
    Detach,
    Away,
    Back,
    DrainOn,
    DrainOff,
    PressureOpen,
    PressureClose,
    DiskOpen,
    DiskClose,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MachineEvent {
    pub at_ms: u64,
    pub sequence: u64,
    pub machine: String,
    pub kind: MachineEventKind,
    pub capacity: Option<Machine>,
}
/// Runner-event kinds the replay turns into machine state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModeledRunnerEvent {
    Attach,
    Detach,
    Drain,
    SelfUpdate,
}
/// Registered kinds the replay does not model, by what they record. Counted, never replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IgnoredRunnerEvent {
    RunnerLifecycle,
    RuntimeHealth,
    DatabaseWriteHealth,
    /// A machine that never attached: refused, or protocol-incompatible.
    ExecutorConnectionRefusal,
    /// Probes and link resets; a reset's detach is its own `executor_detached` row.
    ExecutorLinkDiagnostics,
    ExecutorSubstrate,
    ListenerTransport,
    /// Rows the runner-event writer dropped, which may include modeled kinds.
    JournalIntegrity,
    MemoryEvidence,
    /// Database maintenance passes: retention and checkpoint folds.
    Retention,
    OperatorAction,
    /// The installed runner's preview seed refreshes: host maintenance, not
    /// placement.
    PreviewSeed,
    /// An issue resolution's settlement latency: issue lifecycle, not
    /// placement.
    IssueResolution,
    /// Completed workload stop measurements, not a placement input.
    ResidentFloor,
    /// A slow turn-end tail: agent lifecycle, not placement.
    TurnEndTail,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunnerEventClass {
    Modeled(ModeledRunnerEvent),
    Ignored(IgnoredRunnerEvent),
}
/// The one classification of the runner-event vocabulary, shared by extraction and corpus
/// validation. It has no wildcard arm, so a newly registered kind does not compile until it is
/// placed here.
pub(in crate::fleet) const fn runner_event_class(kind: RunnerEventKind) -> RunnerEventClass {
    use IgnoredRunnerEvent as I;
    use ModeledRunnerEvent as M;
    use RunnerEventClass::{Ignored, Modeled};
    use RunnerEventKind as K;
    match kind {
        K::ExecutorAttached => Modeled(M::Attach),
        K::ExecutorDetached => Modeled(M::Detach),
        K::ExecutorDrainChanged => Modeled(M::Drain),
        K::ExecutorSelfUpdate => Modeled(M::SelfUpdate),
        K::RunnerStarted | K::RunnerHandoff | K::AppVersionChanged => Ignored(I::RunnerLifecycle),
        K::RuntimeStall | K::RuntimeRecovered => Ignored(I::RuntimeHealth),
        K::DatabaseWriteStalled
        | K::DatabaseWriteRecovered
        | K::DatabaseWriteSelfRestart
        | K::DatabaseWriteSelfRestartDeclined
        | K::DatabaseFoldsFailing
        | K::DatabaseFoldsRecovered => Ignored(I::DatabaseWriteHealth),
        K::ExecutorAttachRefused | K::ExecutorProtocolIncompatible => {
            Ignored(I::ExecutorConnectionRefusal)
        }
        K::ExecutorReachProbed | K::ExecutorLinkReset => Ignored(I::ExecutorLinkDiagnostics),
        K::ExecutorSubstrateFailed => Ignored(I::ExecutorSubstrate),
        K::ListenerRestaged | K::ListenerAckMismatch | K::TransportOutage => {
            Ignored(I::ListenerTransport)
        }
        K::JournalGap => Ignored(I::JournalIntegrity),
        K::MemoryEvidenceUnreadable => Ignored(I::MemoryEvidence),
        K::RetentionPass | K::CheckpointPass | K::ClaudeTranscriptRetention => {
            Ignored(I::Retention)
        }
        K::OperatorRequestAcceptChanged
        | K::OperatorRequestAcceptRefused
        | K::FencedCommandServedByRead
        | K::FencedCommandRanDirectly
        | K::ExecutorLeaseChanged => Ignored(I::OperatorAction),
        K::PreviewSeedRefreshed | K::PreviewSeedFailed => Ignored(I::PreviewSeed),
        K::IssueResolutionSettled => Ignored(I::IssueResolution),
        K::ResidentFloorEpisode => Ignored(I::ResidentFloor),
        K::TurnEndTailSlow => Ignored(I::TurnEndTail),
    }
}
/// Which `runner_events` rows a split's coverage counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunnerEventBoundary {
    /// Rows whose `occurred_at_ms` lies in a retained trace's closed reach: from its region start
    /// to the later of its trace end and its longest seeded occupant's recorded end. A row inside
    /// several of the split's reaches counts once; excluded regions and state carried in from
    /// before a reach are not counted.
    #[serde(rename = "retained-trace-spans-v1")]
    RetainedTraceSpansV1,
    /// Rows outside every retained trace span of both splits: excluded regions, gaps between
    /// regions and splits, and time before or after them. Disclosed once for the capture, never
    /// replayed, and no completeness claim.
    #[serde(rename = "outside-retained-spans-v1")]
    OutsideRetainedSpansV1,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerEventCount {
    pub kind: String,
    pub class: RunnerEventClass,
    pub rows: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerEventCoverage {
    pub boundary: RunnerEventBoundary,
    pub kinds: Vec<RunnerEventCount>,
}
impl RunnerEventCoverage {
    /// One entry per registered kind, in `RunnerEventKind::ALL` order, counting `rows`.
    pub(in crate::fleet) fn from_rows(
        rows: impl IntoIterator<Item = RunnerEventKind>,
    ) -> Result<Self, String> {
        let mut kinds: Vec<_> = RunnerEventKind::ALL
            .iter()
            .map(|&kind| RunnerEventCount {
                kind: kind.as_str().into(),
                class: runner_event_class(kind),
                rows: 0,
            })
            .collect();
        for kind in rows {
            kinds
                .iter_mut()
                .find(|count| count.kind == kind.as_str())
                .ok_or("runner event kind is missing from the registered vocabulary")?
                .rows += 1;
        }
        Ok(Self {
            boundary: RunnerEventBoundary::RetainedTraceSpansV1,
            kinds,
        })
    }
    pub(in crate::fleet) fn outside_retained_spans(
        rows: impl IntoIterator<Item = RunnerEventKind>,
    ) -> Result<Self, String> {
        Ok(Self {
            boundary: RunnerEventBoundary::OutsideRetainedSpansV1,
            ..Self::from_rows(rows)?
        })
    }
    pub(in crate::fleet) fn validate(&self, boundary: RunnerEventBoundary) -> Result<(), String> {
        if self.boundary != boundary {
            return Err("runner event coverage has the wrong boundary".into());
        }
        if self.kinds.len() != RunnerEventKind::ALL.len()
            || self
                .kinds
                .iter()
                .zip(RunnerEventKind::ALL)
                .any(|(count, kind)| {
                    count.kind != kind.as_str() || count.class != runner_event_class(kind)
                })
        {
            return Err("runner event coverage is not the registered vocabulary in order".into());
        }
        Ok(())
    }
    /// A dropped-row gap inside the split's retained spans may hide attach, detach, drain or
    /// self-update rows the replay depends on, so such a split cannot be frozen.
    pub fn require_journal_integrity(&self) -> Result<(), String> {
        let gaps: u64 = self
            .kinds
            .iter()
            .filter(|c| c.class == RunnerEventClass::Ignored(IgnoredRunnerEvent::JournalIntegrity))
            .map(|c| c.rows)
            .sum();
        if gaps > 0 {
            return Err(format!(
                "{gaps} runner-event journal gap rows inside retained spans; modeled machine state may be missing"
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionKindCounts {
    pub command: u64,
    pub residency: u64,
}
impl AdmissionKindCounts {
    fn add(&mut self, kind: CellAdmissionKind) {
        *match kind {
            CellAdmissionKind::Command => &mut self.command,
            CellAdmissionKind::Residency => &mut self.residency,
        } += 1;
    }
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionKindEvidence {
    pub arrivals: AdmissionKindCounts,
    pub initial_running: AdmissionKindCounts,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceEvidence {
    pub machine: String,
    pub work_class: PlacementWorkClass,
    pub duration_ms: u64,
    pub warm: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Trace {
    pub id: String,
    pub split: Split,
    /// Start relative to the extraction window, not the simulator clock.
    pub source_start_ms: u64,
    pub duration_ms: u64,
    pub offer_latency_ms: u64,
    pub initially_attached: Vec<String>,
    pub arrivals: Vec<Arrival>,
    pub initial_running: Vec<InitialRunning>,
    pub events: Vec<MachineEvent>,
    pub service_evidence: Vec<ServiceEvidence>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Corpus {
    pub header: CorpusHeader,
    pub machines: Vec<Machine>,
    pub host_memory_groups: BTreeMap<String, HostMemoryGroup>,
    pub traces: Vec<Trace>,
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "record",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Record {
    Header(CorpusHeader),
    Machines(MachinesRecord),
    Trace(Trace),
}

pub fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
impl Corpus {
    pub fn to_jsonl(&self) -> Result<Vec<u8>, String> {
        let mut bytes = Vec::new();
        for record in std::iter::once(Record::Header(self.header.clone()))
            .chain(std::iter::once(Record::Machines(MachinesRecord {
                machines: self.machines.clone(),
                host_memory_groups: self.host_memory_groups.clone(),
            })))
            .chain(self.traces.iter().cloned().map(Record::Trace))
        {
            serde_json::to_writer(&mut bytes, &record).map_err(|e| e.to_string())?;
            bytes.push(b'\n');
        }
        Ok(bytes)
    }
    pub fn load(path: &Path, expected_sha256: &str, split: Split) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
        if sha256(&bytes) != expected_sha256 {
            return Err("corpus digest mismatch".into());
        }
        Self::parse_jsonl(&bytes, split)
    }
    pub fn parse_jsonl(bytes: &[u8], split: Split) -> Result<Self, String> {
        let mut records = bytes
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice::<Record>(line).map_err(|e| e.to_string()));
        let Some(Record::Header(header)) = records.next().transpose()? else {
            return Err("missing corpus header".into());
        };
        if header.schema_version != SCHEMA_VERSION || header.split != split {
            return Err("corpus schema or split mismatch".into());
        }
        let Some(Record::Machines(machines)) = records.next().transpose()? else {
            return Err("missing machines record".into());
        };
        let mut traces = Vec::new();
        for record in records {
            let Record::Trace(trace) = record? else {
                return Err("unexpected corpus record".into());
            };
            if trace.split != split {
                return Err("trace split mismatch".into());
            }
            traces.push(trace);
        }
        let corpus = Self {
            header,
            machines: machines.machines,
            host_memory_groups: machines.host_memory_groups,
            traces,
        };
        corpus.validate()?;
        Ok(corpus)
    }
}

impl Corpus {
    pub fn validate_seat_model(&self) -> Result<(), String> {
        match self.header.seat_model {
            SeatModel::Pre1502 => {}
        }
        for arrival in self.traces.iter().flat_map(|trace| {
            trace
                .arrivals
                .iter()
                .chain(trace.initial_running.iter().map(|r| &r.arrival))
        }) {
            if arrival.queued_at_unix_ms < QUEUED_AT_EPOCH_FLOOR_UNIX_MS {
                return Err("queued_at_unix_ms is below the absolute epoch floor".into());
            }
            if arrival.queued_at_unix_ms >= SEAT_MODEL_CUTOFF_UNIX_MS {
                return Err("pre-1502 arrival is at or after seat deployment".into());
            }
            if arrival.standing && arrival.reserve_from_ms > arrival.at_ms {
                return Err("pre-1502 standing arrival lacks immediate entitlement".into());
            }
        }
        for trace in &self.traces {
            let mut origin = None;
            for arrival in &trace.arrivals {
                let offset = arrival
                    .queued_at_unix_ms
                    .checked_sub(arrival.at_ms)
                    .ok_or("absolute queue time precedes relative arrival time")?;
                if offset < QUEUED_AT_EPOCH_FLOOR_UNIX_MS {
                    return Err("trace origin is below the absolute epoch floor".into());
                }
                if origin.is_some_and(|previous| previous != offset) {
                    return Err("inconsistent absolute queue-time origin within trace".into());
                }
                origin = Some(offset);
            }
            // Seeded occupants clamp at_ms at zero when queued before the trace.
        }
        Ok(())
    }
    /// Counts arrivals, not seeded occupants; a missing retained join is explicit no_join.
    pub fn request_origin_counts(&self) -> RequestOriginCounts {
        let mut counts = RequestOriginCounts::default();
        for arrival in self.traces.iter().flat_map(|trace| &trace.arrivals) {
            let count = match arrival.request_origin {
                RequestOrigin::RequestOriginRequestedCadence => {
                    &mut counts.request_origin_requested_cadence
                }
                RequestOrigin::RequestOriginOrdinary => &mut counts.request_origin_ordinary,
                RequestOrigin::RequestOriginMainCadence => &mut counts.request_origin_main_cadence,
                RequestOrigin::JoinedOriginIncomplete => &mut counts.joined_origin_incomplete,
                RequestOrigin::JoinedOriginConflict => &mut counts.joined_origin_conflict,
                RequestOrigin::NoJoin => &mut counts.no_join,
            };
            *count += 1;
        }
        counts
    }
    /// Counts stored records, each once: every trace arrival and every seeded occupant of every
    /// trace. An entry that arrives in one trace and is seeded into a later one, or is seeded
    /// into two, is replayed in each and so is a record in each.
    pub fn admission_kind_evidence(&self) -> AdmissionKindEvidence {
        let mut evidence = AdmissionKindEvidence::default();
        for trace in &self.traces {
            for arrival in &trace.arrivals {
                evidence.arrivals.add(arrival.admission_kind);
            }
            for running in &trace.initial_running {
                evidence.initial_running.add(running.arrival.admission_kind);
            }
        }
        evidence
    }
    pub fn validate(&self) -> Result<(), String> {
        use std::collections::BTreeSet;
        self.validate_seat_model()?;
        self.peer_protocol_era()?;
        if self.header.schema_version != SCHEMA_VERSION {
            return Err("unsupported corpus schema".into());
        }
        match self.header.admission_model {
            AdmissionModel::AttemptSentinelV1 => {}
        }
        self.header
            .runner_events
            .validate(RunnerEventBoundary::RetainedTraceSpansV1)?;
        if self.header.command_class_coverage.classified_checks
            > self.header.command_class_coverage.check_arrivals
        {
            return Err("invalid classification coverage".into());
        }
        let mut machines = BTreeSet::new();
        for m in &self.machines {
            if !machines.insert(m.id.as_str()) {
                return Err("duplicate machine id".into());
            }
            if !["macos", "linux", "windows"].contains(&m.os.as_str())
                || !["aarch64", "x86_64", "arm64", "x64"].contains(&m.arch.as_str())
            {
                return Err("unknown machine platform".into());
            }
            if m.cores == 0
                || m.concurrency_limit == 0
                || m.total_memory_bytes == 0
                || m.memory_budget_bytes > m.total_memory_bytes
            {
                return Err("invalid machine capacity".into());
            }
        }
        let mut grouped = BTreeSet::new();
        for (id, group) in &self.host_memory_groups {
            if id.is_empty() || group.members.is_empty() || group.ceiling_bytes == 0 {
                return Err("invalid host memory group".into());
            }
            for member in &group.members {
                if !machines.contains(member.as_str()) || !grouped.insert(member) {
                    return Err("unknown or multiply grouped machine".into());
                }
            }
        }
        let mut traces = BTreeSet::new();
        let mut arrivals = BTreeSet::new();
        for t in &self.traces {
            if t.split != self.header.split || !traces.insert(t.id.as_str()) {
                return Err("duplicate or foreign trace".into());
            }
            let mut local = BTreeSet::new();
            for a in &t.arrivals {
                if !arrivals.insert(a.id.as_str()) || !local.insert(a.id.as_str()) {
                    return Err("duplicate arrival id".into());
                }
                if a.waiting_since_ms > a.at_ms
                    || a.at_ms > t.duration_ms
                    || a.horizon_ms < a.at_ms
                    || a.withdrawal_ms.is_some_and(|time| time < a.at_ms)
                {
                    return Err("arrival time causality violated".into());
                }
                validate_arrival(a, &machines)?;
            }
            let mut attached = BTreeSet::new();
            for m in &t.initially_attached {
                if !machines.contains(m.as_str()) || !attached.insert(m) {
                    return Err("invalid initial attachment".into());
                }
            }
            for running in &t.initial_running {
                if !machines.contains(running.machine.as_str())
                    || !local.insert(running.arrival.id.as_str())
                    || running.remaining_ms == 0
                {
                    return Err("invalid initial running state".into());
                }
                validate_arrival(&running.arrival, &machines)?;
            }
            for e in &t.events {
                if e.at_ms > t.duration_ms
                    || !machines.contains(e.machine.as_str())
                    || e.capacity.as_ref().is_some_and(|m| m.id != e.machine)
                {
                    return Err("invalid machine event".into());
                }
            }
        }
        Ok(())
    }
}
fn validate_arrival(
    a: &Arrival,
    machines: &std::collections::BTreeSet<&str>,
) -> Result<(), String> {
    for m in a
        .pinned_machine
        .iter()
        .chain(a.home_machine.iter())
        .chain(a.historical_machine.iter())
        .chain(a.process_evidence_by_machine.keys())
        .chain(a.hard_key_facts_by_machine.keys())
        .chain(a.selector.iter().filter_map(|s| s.machine.as_ref()))
    {
        if !machines.contains(m.as_str()) {
            return Err("arrival references unknown machine".into());
        }
    }
    if a.observed_duration_ms.is_some() && a.historical_machine.is_none() {
        return Err("invalid service observation".into());
    }
    if a.verdict_platforms
        .iter()
        .any(|p| !["macos", "linux", "windows"].contains(&p.as_str()))
    {
        return Err("unknown verdict platform".into());
    }
    Ok(())
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exclusions {
    pub retained_arrivals: u64,
    pub excluded_arrivals: u64,
    pub retained_regions: u64,
    pub excluded_regions: u64,
    pub excluded_span_ms: u64,
    pub retained_span_ms: u64,
    pub excluded_fraction: f64,
    pub retained_fraction: f64,
    pub by_reason: Vec<ExclusionCount>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExclusionReason {
    UnknownInitialRemaining,
    MissingInitialContext,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExclusionCount {
    pub reason: ExclusionReason,
    pub arrivals: u64,
    pub regions: u64,
    pub span_ms: u64,
}
impl Exclusions {
    pub fn excluded_share(&self) -> f64 {
        let total = self
            .retained_arrivals
            .saturating_add(self.excluded_arrivals);
        if total == 0 {
            0.0
        } else {
            self.excluded_arrivals as f64 / total as f64
        }
    }
    pub fn require_freeze_coverage(&self) -> Result<(), String> {
        if self.excluded_share() > 0.10 {
            Err("more than 10% of split arrivals excluded".into())
        } else {
            Ok(())
        }
    }
}
/// Measured separation of one capture's two splits, recomputed from their stored records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SplitSeparation {
    /// Latest source time any tuning member or seeded occupant reaches.
    pub tuning_reach_ms: Option<u64>,
    pub heldout_first_start_ms: Option<u64>,
    pub gap_ms: Option<u64>,
    /// Tuning and heldout trace pairs whose reaches intersect.
    pub overlapping_trace_pairs: u64,
    /// Member or seeded identities present in both splits, in either role.
    pub shared_identities: u64,
}
/// A retained trace's closed reach in source time: from its region start to the later of its
/// trace end and its longest seeded occupant's recorded end, since that occupant's recorded
/// service still runs there. Split files can come from outside freeze, so an end past `u64::MAX`
/// is refused rather than wrapped or saturated. Runner-event counting and split separation both
/// use this one interval.
pub(in crate::fleet) fn retained_reach(trace: &Trace) -> Result<(u64, u64), String> {
    let span = trace
        .initial_running
        .iter()
        .map(|r| r.remaining_ms)
        .fold(trace.duration_ms, u64::max);
    let end = trace.source_start_ms.checked_add(span).ok_or_else(|| {
        format!(
            "{:?} trace {} reach overflows: source start {} plus span {span}",
            trace.split, trace.id, trace.source_start_ms
        )
    })?;
    Ok((trace.source_start_ms, end))
}
/// The same reach in absolute journal time, where runner-event rows are stamped: shifted by the
/// extraction origin, from which `source_start_ms` is measured.
pub(in crate::fleet) fn absolute_retained_reach(
    trace: &Trace,
    origin_unix_ms: u64,
) -> Result<(u64, u64), String> {
    let (start, end) = retained_reach(trace)?;
    let shift = |at: u64| {
        origin_unix_ms.checked_add(at).ok_or_else(|| {
            format!(
                "{:?} trace {} reach {at} overflows the extraction origin {origin_unix_ms}",
                trace.split, trace.id
            )
        })
    };
    Ok((shift(start)?, shift(end)?))
}
type TraceReach<'a> = (&'a Trace, (u64, u64));

fn trace_reaches(corpus: &Corpus) -> Result<Vec<TraceReach<'_>>, String> {
    corpus
        .traces
        .iter()
        .map(|trace| retained_reach(trace).map(|reach| (trace, reach)))
        .collect()
}
/// Every member and seeded identity of a split, with each role it plays and where.
fn split_roles(corpus: &Corpus) -> Result<BTreeMap<&str, Vec<String>>, String> {
    let mut roles: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for (trace, (start, end)) in trace_reaches(corpus)? {
        for arrival in &trace.arrivals {
            roles
                .entry(arrival.id.as_str())
                .or_default()
                .push(format!("member of {} [{start}, {end}]", trace.id));
        }
        for running in &trace.initial_running {
            roles
                .entry(running.arrival.id.as_str())
                .or_default()
                .push(format!("seeded in {} [{start}, {end}]", trace.id));
        }
    }
    Ok(roles)
}
/// The one split-isolation check, run at extraction and again at freeze on the files freeze is
/// given. Refuses any member or seeded identity in both splits, any intersecting reaches, and a
/// heldout start less than the purge hour after the last tuning reach, naming every offender.
/// Identities, trace ids and source times are sanitized values.
pub fn split_separation(tuning: &Corpus, heldout: &Corpus) -> Result<SplitSeparation, String> {
    if tuning.header.split != Split::Tuning
        || heldout.header.split != Split::Heldout
        || tuning.header.corpus_id != heldout.header.corpus_id
    {
        return Err("split separation needs the tuning and heldout splits of one capture".into());
    }
    let (tuning_reaches, heldout_reaches) = (trace_reaches(tuning)?, trace_reaches(heldout)?);
    let mut offenders = Vec::new();
    let mut overlapping_trace_pairs = 0;
    for (t, (ts, te)) in &tuning_reaches {
        for (h, (hs, he)) in &heldout_reaches {
            if ts <= he && hs <= te {
                overlapping_trace_pairs += 1;
                offenders.push(format!(
                    "tuning {} [{ts}, {te}] overlaps heldout {} [{hs}, {he}]",
                    t.id, h.id
                ));
            }
        }
    }
    let tuning_reach_ms = tuning_reaches.iter().map(|(_, (_, end))| *end).max();
    let heldout_first_start_ms = heldout_reaches.iter().map(|(_, (start, _))| *start).min();
    if let (Some(reach), Some(start)) = (tuning_reach_ms, heldout_first_start_ms) {
        let earliest = reach
            .checked_add(PURGE_GAP_MS)
            .ok_or_else(|| format!("last tuning reach {reach} plus the purge hour overflows"))?;
        if start < earliest {
            offenders.push(format!(
                "heldout starts at {start}, less than the purge hour after the last tuning reach {reach}"
            ));
        }
    }
    let (tuning_roles, heldout_roles) = (split_roles(tuning)?, split_roles(heldout)?);
    let mut shared_identities = 0;
    for (id, tuning_role) in &tuning_roles {
        if let Some(heldout_role) = heldout_roles.get(id) {
            shared_identities += 1;
            offenders.push(format!(
                "identity {id} is tuning {} and heldout {}",
                tuning_role.join(", "),
                heldout_role.join(", ")
            ));
        }
    }
    if !offenders.is_empty() {
        return Err(format!("splits are not isolated: {}", offenders.join("; ")));
    }
    // Every check passed, so heldout starts at least the purge hour after the tuning reach and
    // this subtraction cannot underflow.
    let gap_ms = tuning_reach_ms
        .zip(heldout_first_start_ms)
        .map(|(reach, start)| start - reach);
    Ok(SplitSeparation {
        tuning_reach_ms,
        heldout_first_start_ms,
        gap_ms,
        overlapping_trace_pairs,
        shared_identities,
    })
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvidenceCoverage {
    pub arrivals: u64,
    pub absent_arrivals: u64,
    pub machine_pairs: u64,
    pub absent_machine_pairs: u64,
}
impl EvidenceCoverage {
    pub fn absent_arrival_share(&self) -> f64 {
        if self.arrivals == 0 {
            0.0
        } else {
            self.absent_arrivals as f64 / self.arrivals as f64
        }
    }
    pub fn absent_machine_pair_share(&self) -> f64 {
        if self.machine_pairs == 0 {
            0.0
        } else {
            self.absent_machine_pairs as f64 / self.machine_pairs as f64
        }
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseArrivals {
    pub before: u64,
    pub after: u64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleasePolicy {
    pub new_base_first_journal_unix_ms: Option<u64>,
    pub arrivals: ReleaseArrivals,
}
