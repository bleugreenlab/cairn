use crate::{link_clock, publishers::EffectivePublishIsolation};
use crate::{
    preparation::{applicable_refusal, refused, PreparationRefusal},
    queue, unix_time_ms,
};
use cairn_common::executor_protocol::{
    executor_names_match, CellRequest, CrossVerdictTarget, ExecutorCapabilities, ExecutorSelector,
    MachineRole, PeerFeature, PeerProtocol, PlacementMobility, PlacementReadings,
    PlacementRejection, PlacementRejectionReason, PlacementWorkClass, ProjectCapability,
    ProjectPlacementRequirements, PublicationCustody, PublicationKind, PublishIsolationEvidence,
    PublishIsolationVerdict, RepositoryLocator, ResidencyHolder, SandboxCapabilityEvidence,
    VerdictTarget, PUBLISH_ISOLATION_STALE_AFTER_MS, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use cairn_common::executor_protocol::{
    needs_build_volume, BuildVolumeReport, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::pipe_health::PipeHealth;
use cairn_common::{
    pipe_health::PipeFloorWork,
    wire_vocabulary::{platforms_admit, CellAdmissionKind},
};
use std::collections::HashMap;
use std::time::Duration;

// WHY: matches the grace an executor gives a silent owner before reclaiming
// its cell; both sides must agree on when silence means absence.
pub const ENVIRONMENT_LEASE_GRACE_MS: u64 = 5 * 60 * 1000;

pub const PROJECT_CONFIG_REFUSAL: &str =
    "this project's .cairn/config.yaml refuses every execution in the project";

pub fn project_config_refusal(error: &str) -> String {
    format!(
        "{PROJECT_CONFIG_REFUSAL} until it loads, because {error}. Fix or revert the file, \
         or run a Cairn build that understands it"
    )
}

pub fn native_verdict_platform(platforms: &[String], os: &str, arch: &str) -> bool {
    platforms.is_empty() || platforms_admit(platforms, os, Some(arch))
}

pub fn cross_verdict_target<'a>(
    platforms: &[String],
    targets: &[CrossVerdictTarget],
    capabilities: &'a ExecutorCapabilities,
) -> Option<&'a VerdictTarget> {
    if native_verdict_platform(platforms, &capabilities.os, &capabilities.arch) {
        return None;
    }
    targets.iter().find_map(|target| {
        if !target.host_os.eq_ignore_ascii_case(&capabilities.os) {
            return None;
        }
        capabilities.cross_linux_targets.iter().find(|advertised| {
            advertised
                .linux_arch()
                .is_some_and(|arch| platforms_admit(platforms, "linux", Some(arch)))
                && advertised.triple == target.triple
                && advertised.sysroot_digest == target.sysroot_digest
        })
    })
}

pub fn admits_verdict_platform(
    platforms: &[String],
    targets: &[CrossVerdictTarget],
    capabilities: &ExecutorCapabilities,
) -> bool {
    native_verdict_platform(platforms, &capabilities.os, &capabilities.arch)
        || cross_verdict_target(platforms, targets, capabilities).is_some()
}

pub struct PublicationIsolation<'a> {
    pub raw: Option<&'a PublishIsolationEvidence>,
    pub effective: Option<&'a EffectivePublishIsolation>,
}

pub fn publication_role_rejection(
    role: MachineRole,
    isolation: PublicationIsolation<'_>,
    publish_kinds: &[PublicationKind],
    publication: Option<PublicationCustody>,
    work_class: PlacementWorkClass,
    pinned_here: bool,
    now_unix_ms: u64,
) -> Option<PlacementRejectionReason> {
    if isolation.raw.is_some() && role != MachineRole::PublishOnly {
        return Some(PlacementRejectionReason::NotPublishEligible {
            why: format!(
                "started as a publisher but enrolled as {}; re-enrol it with --role publishOnly",
                role.as_str()
            ),
        });
    }
    if role == MachineRole::ExplicitOnly && publication.is_some() {
        return Some(PlacementRejectionReason::RoleExcluded {
            role,
            work_class,
            publication_leg: true,
        });
    }
    match publication {
        None => (!role.accepts(work_class) && (!pinned_here || role == MachineRole::ExplicitOnly))
            .then_some(PlacementRejectionReason::RoleExcluded {
                role,
                work_class,
                publication_leg: false,
            }),
        Some(custody) => {
            if let Some(why) = publish_kind_refusal(role, publish_kinds, custody.kind) {
                Some(PlacementRejectionReason::NotPublishEligible { why })
            } else if custody.publisher_required {
                let refusal = match isolation.effective {
                    Some(
                        EffectivePublishIsolation::LocalPass
                        | EffectivePublishIsolation::WindowsCrossCheckPass,
                    ) => None,
                    Some(EffectivePublishIsolation::Refused(reason)) => Some(reason.clone()),
                    None => publisher_ineligibility(role, isolation.raw, now_unix_ms),
                };
                refusal.map(|why| PlacementRejectionReason::NotPublishEligible { why })
            } else if !role.takes_publication_legs() && !pinned_here {
                Some(PlacementRejectionReason::RoleExcluded {
                    role,
                    work_class,
                    publication_leg: true,
                })
            } else {
                None
            }
        }
    }
}

pub fn publish_kind_refusal(
    role: MachineRole,
    publish_kinds: &[PublicationKind],
    kind: PublicationKind,
) -> Option<String> {
    (role == MachineRole::PublishOnly && !publish_kinds.contains(&kind)).then(|| {
        format!(
            "publishes {}, not {}",
            publish_kinds
                .iter()
                .map(|kind| kind.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            kind.as_str()
        )
    })
}

pub fn publisher_ineligibility(
    role: MachineRole,
    evidence: Option<&PublishIsolationEvidence>,
    now_unix_ms: u64,
) -> Option<String> {
    if role != MachineRole::PublishOnly {
        return Some(format!("role {}", role.as_str()));
    }
    let Some(evidence) = evidence else {
        return Some("isolation unmeasured: executor not started as a publisher".into());
    };
    match &evidence.verdict {
        PublishIsolationVerdict::Unmeasured { reason } => {
            Some(format!("isolation unmeasured: {reason}"))
        }
        PublishIsolationVerdict::Fail { reason } => Some(format!("isolation FAIL: {reason}")),
        PublishIsolationVerdict::Pass => {
            let age = now_unix_ms.saturating_sub(evidence.measured_at_unix_ms);
            (age > PUBLISH_ISOLATION_STALE_AFTER_MS)
                .then(|| format!("isolation measured {}m ago; stale", age / 60_000))
        }
    }
}

pub fn describe_room_taken_first(machines: &[String]) -> String {
    format!(
        "main cadence, tip unobserved: takes the next freed room on {}",
        machines.join(", ")
    )
}

pub fn describe_memory_rejections(rejected: &[PlacementRejection]) -> Option<String> {
    let rows: Vec<String> = rejected
        .iter()
        .filter(|rejection| {
            matches!(
                rejection.reason,
                PlacementRejectionReason::MemoryKillExcluded { .. }
                    | PlacementRejectionReason::RepeatSoloOom { .. }
                    | PlacementRejectionReason::ProcessTooLarge(_)
                    | PlacementRejectionReason::ExceedsMemoryCeiling { .. }
            )
        })
        .map(|rejection| {
            format!(
                "{}: {}",
                rejection.executor_name,
                rejection.reason.describe()
            )
        })
        .collect();
    (!rows.is_empty()).then(|| rows.join("; "))
}

pub struct PlacementRejectionLog(
    cairn_core_base::repeat_report::KeyedRepeatReporter<(String, String)>,
);

impl PlacementRejectionLog {
    pub fn note(
        &mut self,
        now: std::time::Instant,
        key: (String, String),
        signature: &str,
    ) -> Option<cairn_core_base::repeat_report::DueReport> {
        self.0.note(now, key, signature)
    }

    pub fn forget(&mut self, matches: impl Fn(&(String, String)) -> bool) {
        self.0.forget(matches);
    }
}

pub const PLACEMENT_REJECTION_REPORT_INTERVAL: Duration = Duration::from_secs(60);

pub fn placement_rejection_line(
    request_id: &str,
    attempt_id: &str,
    rejection: &PlacementRejection,
) -> String {
    match serde_json::to_string(rejection) {
        Ok(rejection) => format!(
            "placement rejection request_id={request_id} attempt_id={attempt_id} rejection={rejection}"
        ),
        Err(error) => format!(
            "placement rejection request_id={request_id} attempt_id={attempt_id} serialization_error={error}"
        ),
    }
}

impl Default for PlacementRejectionLog {
    fn default() -> Self {
        Self(cairn_core_base::repeat_report::KeyedRepeatReporter::new(
            PLACEMENT_REJECTION_REPORT_INTERVAL,
        ))
    }
}

pub fn placement_rejection_log_level(rejection: &PlacementRejection) -> log::Level {
    match rejection.reason {
        PlacementRejectionReason::Declined { .. }
        | PlacementRejectionReason::Held { .. }
        | PlacementRejectionReason::ProvisioningTurn { .. }
        | PlacementRejectionReason::CadenceTurn { .. }
        | PlacementRejectionReason::WaitingForRoom { .. } => log::Level::Debug,
        // WHY: a structural filter says why a machine was never a candidate,
        // not that anything is wrong with it.
        PlacementRejectionReason::SelectorMismatch { .. }
        | PlacementRejectionReason::PinMismatch { .. }
        | PlacementRejectionReason::RoleExcluded { .. }
        | PlacementRejectionReason::ExplicitExecutorRequired { .. }
        | PlacementRejectionReason::UntrustedVerdictPlatform { .. }
        | PlacementRejectionReason::NotColocated
        | PlacementRejectionReason::AvoidedInfrastructure => log::Level::Debug,
        PlacementRejectionReason::PreparationToolchainMissing { .. }
        | PlacementRejectionReason::PreparationRefused { .. }
        | PlacementRejectionReason::BuildPrerequisitesMissing { .. }
        | PlacementRejectionReason::GithubCredentialMissing { .. }
        | PlacementRejectionReason::NotPublishEligible { .. }
        | PlacementRejectionReason::FenceUnavailable { .. }
        | PlacementRejectionReason::BucketProjectionIsolationUnavailable => log::Level::Info,
        _ => log::Level::Warn,
    }
}

pub fn declined_rejection(decline: &queue::EntryDecline) -> PlacementRejectionReason {
    PlacementRejectionReason::Declined {
        reason: decline.reason,
        detail: decline.detail.clone(),
        declined_at_unix_ms: decline.at_unix_ms,
    }
}

pub fn answered_by_journal(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::Declined { .. }
            | PlacementRejectionReason::Held { .. }
            | PlacementRejectionReason::ConnectionStale { .. }
            | PlacementRejectionReason::OfferUnanswered { .. }
            | PlacementRejectionReason::RunnerNotListening { .. }
            | PlacementRejectionReason::TelemetryGap { .. }
            | PlacementRejectionReason::TelemetryStale { .. }
            | PlacementRejectionReason::InsufficientMemory { .. }
            | PlacementRejectionReason::InsufficientVolume { .. }
            | PlacementRejectionReason::WaitingForRoom { .. }
    )
}

pub fn account_from_journal(
    mut rejected: Vec<PlacementRejection>,
    journal: &[PlacementRejection],
) -> Vec<PlacementRejection> {
    for decline in journal {
        match rejected
            .iter_mut()
            .find(|row| row.executor_id == decline.executor_id)
        {
            Some(row) if answered_by_journal(&row.reason) => row.reason = decline.reason.clone(),
            Some(_) => {}
            None => rejected.push(decline.clone()),
        }
    }
    rejected
}

pub fn describe_declines(rejected: &[PlacementRejection]) -> String {
    let rows: Vec<String> = rejected
        .iter()
        .filter(|rejection| waits_on_machine(&rejection.reason))
        .map(|rejection| {
            format!(
                "{} {}",
                rejection.executor_name,
                match &rejection.reason {
                    PlacementRejectionReason::TelemetryStale {
                        age_ms,
                        stale_after_ms,
                        ..
                    } => {
                        let returns_by = unix_time_ms()
                            .saturating_sub(*age_ms)
                            .saturating_add(*stale_after_ms)
                            .saturating_add(ENVIRONMENT_LEASE_GRACE_MS);
                        format!(
                            "{}; waiting for fresh telemetry by {}",
                            rejection.reason.describe(),
                            cairn_common::executor_protocol::describe_clock(returns_by),
                        )
                    }
                    _ => rejection.reason.describe(),
                }
            )
        })
        .collect();
    if rows.is_empty() {
        String::new()
    } else {
        format!(" Waited on: {}.", rows.join("; "))
    }
}

pub fn placement_readings(
    machine: &cairn_common::executor_protocol::MachineTelemetry,
) -> PlacementReadings {
    PlacementReadings {
        cpu: machine.cpu.clone(),
        memory: machine.memory.clone(),
        volume: machine.volume.clone(),
    }
}

pub fn repository_is_transferable(repository: &RepositoryLocator) -> bool {
    !matches!(repository, RepositoryLocator::ExistingCheckout { .. })
}

pub fn repository_locator_name(repository: &RepositoryLocator) -> &'static str {
    match repository {
        RepositoryLocator::ColocatedPath { .. } => "a colocated checkout",
        RepositoryLocator::ExistingCheckout { .. } => "an existing checkout",
        RepositoryLocator::ManagedObjects { .. } => "managed objects",
        RepositoryLocator::ScratchOnly { .. } => "scratch-only storage",
    }
}

pub fn aggregate_batch_learned_estimates(
    items: &[Option<cairn_common::executor_protocol::LearnedResourceEstimate>],
) -> Option<cairn_common::executor_protocol::LearnedResourceEstimate> {
    let mut items = items.iter();
    let mut aggregate = items.next()?.clone()?;
    for item in items {
        let item = item.as_ref()?;
        aggregate.sample_count = aggregate.sample_count.min(item.sample_count);
        aggregate.upper_duration_ms = match (aggregate.upper_duration_ms, item.upper_duration_ms) {
            (Some(total), Some(value)) => Some(total.saturating_add(value)),
            _ => None,
        };
        aggregate.upper_peak_rss_bytes =
            match (aggregate.upper_peak_rss_bytes, item.upper_peak_rss_bytes) {
                (Some(current), Some(value)) => Some(current.max(value)),
                _ => None,
            };
        aggregate.upper_disk_growth_bytes = match (
            aggregate.upper_disk_growth_bytes,
            item.upper_disk_growth_bytes,
        ) {
            (Some(current), Some(value)) => Some(current.max(value)),
            _ => None,
        };
    }
    Some(aggregate)
}

pub fn clamp_declared_concurrency(
    declared: u32,
    pricing: &crate::reservation_plan::PricingFacts,
) -> u32 {
    // WHY: the executor admits against this same budget; a separately derived
    // one let an exclusive lane share a small host.
    declared.min(pricing.concurrency_budget)
}

pub fn waits_on_machine(reason: &PlacementRejectionReason) -> bool {
    if let PlacementRejectionReason::TelemetryStale {
        age_ms,
        stale_after_ms,
        ..
    } = reason
    {
        return age_ms.saturating_sub(*stale_after_ms) < ENVIRONMENT_LEASE_GRACE_MS;
    }
    matches!(
        reason,
        PlacementRejectionReason::Declined { .. }
            | PlacementRejectionReason::Held { .. }
            | PlacementRejectionReason::UpdatePending { .. }
            | PlacementRejectionReason::Reconnecting { .. }
            | PlacementRejectionReason::ModelResident { .. }
            | PlacementRejectionReason::ProvisioningTurn { .. }
            | PlacementRejectionReason::CadenceTurn { .. }
            | PlacementRejectionReason::WaitingForRoom { .. }
            | PlacementRejectionReason::PeerProtocol { .. }
            | PlacementRejectionReason::Leased { .. }
    )
}

pub fn setup_toolchain_deficiency(
    capabilities: &ExecutorCapabilities,
    project_id: &str,
    requirements: &ProjectPlacementRequirements,
) -> Option<PlacementRejectionReason> {
    let mut missing = Vec::new();
    let mut evidence = Vec::new();
    for required in &requirements.setup_toolchains {
        let Some(gap) = capabilities.unadvertised_toolchain(required) else {
            continue;
        };
        if matches!(
            gap,
            cairn_common::executor_protocol::UnadvertisedToolchain::NotMeasured(_)
        ) {
            continue;
        }
        missing.push(required.clone());
        evidence.extend(gap.describe(required));
    }
    (!missing.is_empty()).then(|| PlacementRejectionReason::PreparationToolchainMissing {
        project_id: project_id.to_string(),
        missing,
        advertised: capabilities.toolchains.clone(),
        evidence,
    })
}

pub fn github_credential_deficiency(
    capabilities: &ExecutorCapabilities,
    project_id: &str,
    requirements: &ProjectPlacementRequirements,
    learned: &crate::learned_requirements::LearnedRepositories,
) -> Option<PlacementRejectionReason> {
    use cairn_common::executor_protocol::GithubRepositoryAccess;
    let evidence = capabilities.github_credential.as_ref()?;
    let without_credential = || evidence.absent_reason().map(str::to_string);
    let declared = requirements
        .capabilities
        .contains(&ProjectCapability::GithubCredential)
        .then(without_credential)
        .flatten();
    let learned = learned
        .get(project_id)
        .filter(|_| requirements.includes_learned);
    let reason = declared.or_else(|| {
        learned?.iter().find_map(|repository| {
            let Some(repository) = repository else {
                return without_credential();
            };
            match evidence.access(repository) {
                Some(GithubRepositoryAccess::Refused { reason }) => {
                    Some(format!("{repository}: {reason}"))
                }
                Some(_) => None,
                None => without_credential(),
            }
        })
    })?;
    Some(PlacementRejectionReason::GithubCredentialMissing {
        project_id: project_id.to_string(),
        reason,
    })
}

pub fn build_prerequisite_deficiency(
    capabilities: &ExecutorCapabilities,
    project_id: &str,
    requirements: &ProjectPlacementRequirements,
    selector: Option<&ExecutorSelector>,
    compiles_rust: bool,
) -> Option<PlacementRejectionReason> {
    const RUST: &str = "rust";
    let needs_rust = compiles_rust
        || requirements
            .setup_toolchains
            .iter()
            .any(|toolchain| toolchain == RUST)
        || selector.is_some_and(|selector| {
            selector
                .required_toolchains
                .iter()
                .any(|toolchain| toolchain == RUST)
        });
    if !needs_rust {
        return None;
    }
    let check = capabilities.build_prerequisites.as_ref()?;
    if check.effective_status() != cairn_common::executor_protocol::BuildPrerequisiteStatus::Missing
    {
        return None;
    }
    let script = cairn_common::toolchain_requirements::prerequisite_script_path(&check.script);
    requirements
        .prerequisite_scripts
        .iter()
        .any(|declared| declared == script)
        .then(|| PlacementRejectionReason::BuildPrerequisitesMissing {
            project_id: project_id.to_string(),
            script: script.to_string(),
            detail: check.detail.clone(),
        })
}

pub enum SelectorShortfall {
    Name {
        wanted: String,
    },
    Platform {
        wanted: String,
    },
    Toolchains {
        missing: Vec<String>,
        states: Vec<String>,
    },
    NestedSandbox(String),
    Containment(String),
    PageCallProgram(String),
    Unreported {
        capability: &'static str,
        advertised_at_unix_ms: u64,
    },
}

impl SelectorShortfall {
    pub fn describe(&self) -> String {
        match self {
            Self::Name { wanted } | Self::Platform { wanted } => format!("not {wanted}"),
            Self::Toolchains { missing, states } if states.is_empty() => {
                format!("does not advertise {}", missing.join(", "))
            }
            Self::Toolchains { missing, states } => format!(
                "does not advertise {} ({})",
                missing.join(", "),
                states.join("; ")
            ),
            Self::NestedSandbox(sentence) => sentence.clone(),
            Self::Containment(edge) => format!("containment: {edge}"),
            Self::PageCallProgram(sentence) => sentence.clone(),
            Self::Unreported {
                capability,
                advertised_at_unix_ms,
            } => format!(
                "{capability} not yet reported since it advertised {}s ago",
                unix_time_ms().saturating_sub(*advertised_at_unix_ms) / 1_000
            ),
        }
    }
}

pub fn selector_shortfall(
    capabilities: &ExecutorCapabilities,
    advertised_at_unix_ms: u64,
    executor_name: impl FnOnce() -> String,
    selector: &ExecutorSelector,
) -> Option<SelectorShortfall> {
    if let Some(wanted) = selector
        .name
        .as_deref()
        .filter(|wanted| !executor_names_match(wanted, &executor_name()))
    {
        return Some(SelectorShortfall::Name {
            wanted: wanted.to_string(),
        });
    }
    if !selector.admits_platform(&capabilities.os, &capabilities.arch) {
        return Some(SelectorShortfall::Platform {
            wanted: selector.platform_label().unwrap_or_default(),
        });
    }
    let mut missing = Vec::new();
    let mut states = Vec::new();
    for required in &selector.required_toolchains {
        if let Some(gap) = capabilities.unadvertised_toolchain(required) {
            missing.push(required.clone());
            states.extend(gap.describe(required));
        }
    }
    if !missing.is_empty() {
        return Some(SelectorShortfall::Toolchains { missing, states });
    }
    let unreported = |capability| SelectorShortfall::Unreported {
        capability,
        advertised_at_unix_ms,
    };
    if nested_sandbox_fit(capabilities, selector) == NestedSandboxFit::Refused {
        return Some(match capabilities.sandbox.as_ref() {
            None => unreported("check-lane nested Seatbelt probe"),
            Some(evidence) => SelectorShortfall::NestedSandbox(nested_sandbox_shortfall(evidence)),
        });
    }
    if selector.containment.is_some() && capabilities.containment.is_none() {
        return Some(unreported("containment probes"));
    }
    if let Some(deficiency) = containment_deficiency(capabilities, selector) {
        return Some(SelectorShortfall::Containment(deficiency));
    }
    selector
        .page_call_programs
        .iter()
        .find_map(|program| capabilities.page_call_program_shortfall(program))
        .map(SelectorShortfall::PageCallProgram)
}

pub fn nested_sandbox_shortfall(evidence: &SandboxCapabilityEvidence) -> String {
    match evidence.nested_sandbox_write_context.as_ref() {
        None => "check lanes need a nested Seatbelt write measured on the check-lane path, and this machine measured it only from the executor's own process (refused until the executor updates)".to_string(),
        Some(context) => format!(
            "check lanes need a nested Seatbelt write and this machine cannot apply one ({}{})",
            evidence.nested_sandbox_write_detail.trim(),
            if context.credential_floor_sha256.is_some() {
                "; operator credential floor"
            } else {
                ""
            }
        ),
    }
}

// WHY: deliberately separate from matches_sandbox_capability, which asks
// whether a machine can run sandbox tests, not whether work is contained.
pub fn containment_deficiency(
    capabilities: &ExecutorCapabilities,
    selector: &ExecutorSelector,
) -> Option<String> {
    let requested = selector.containment.as_ref()?;
    match &capabilities.containment {
        None => Some(
            "this executor predates containment reporting, so no edge has evidence".to_string(),
        ),
        Some(observations) => observations
            .satisfies(requested)
            .err()
            .map(|refusal| refusal.describe()),
    }
}

pub fn native_dev_host_deficiency(
    capabilities: &ExecutorCapabilities,
    eligible: Option<bool>,
) -> Option<String> {
    use cairn_common::executor_protocol::{
        EdgeId, EdgeRequirement, MaximumDisposition, WorkloadEnvelope,
    };

    if capabilities.os != "macos" {
        return Some("native dev instances require macOS".into());
    }
    match eligible {
        Some(true) => {}
        Some(false) => return Some("the executor refuses to host native dev instances".into()),
        None => return Some("this connection has not reported native dev host eligibility".into()),
    }
    let edge = EdgeId::ExecutorInferenceRead;
    containment_deficiency(
        capabilities,
        &ExecutorSelector {
            containment: Some(WorkloadEnvelope {
                process_class: edge.definition().key.process_class,
                edges: vec![EdgeRequirement {
                    edge,
                    maximum_disposition: MaximumDisposition::Refused,
                }],
            }),
            ..Default::default()
        },
    )
}

pub fn matches_sandbox_capability(
    capabilities: &ExecutorCapabilities,
    selector: &ExecutorSelector,
) -> bool {
    nested_sandbox_fit(capabilities, selector) == NestedSandboxFit::Satisfied
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NestedSandboxFit {
    Satisfied,
    Waivable,
    Refused,
}

pub fn nested_sandbox_fit(
    capabilities: &ExecutorCapabilities,
    selector: &ExecutorSelector,
) -> NestedSandboxFit {
    if !selector.requires_macos_nested_sandbox_write
        || !capabilities.os.eq_ignore_ascii_case("macos")
    {
        return NestedSandboxFit::Satisfied;
    }
    match capabilities.sandbox.as_ref() {
        Some(evidence) if evidence.check_lane_can_nest() => NestedSandboxFit::Satisfied,
        Some(evidence) if evidence.check_lane_floor_refuses_nesting() => NestedSandboxFit::Waivable,
        _ => NestedSandboxFit::Refused,
    }
}

pub fn nested_sandbox_summary(evidence: &SandboxCapabilityEvidence) -> String {
    let state = if evidence.nested_sandbox_write_context.is_none() {
        "unverified (measured from the executor's own process, which no check lane runs in; refused until the executor updates)"
    } else if evidence.nested_sandbox_write_available {
        "available"
    } else {
        "unavailable"
    };
    format!(
        "CAIRN_SANDBOXED={}, check-lane nested Seatbelt write={state}",
        if evidence.cairn_sandboxed_marker {
            "set"
        } else {
            "unset"
        },
    )
}

#[derive(Clone, Copy)]
pub struct PlacementScope<'a> {
    pub project_id: &'a str,
    pub repository: &'a RepositoryLocator,
    pub selector: Option<&'a ExecutorSelector>,
    pub pinned_executor_id: Option<&'a str>,
    pub explicit_executor_name: Option<&'a str>,
    pub resident_executor_id: Option<&'a str>,
    pub mobility: PlacementMobility,
    pub verdict_platforms: &'a [String],
    pub cross_verdict_targets: &'a [CrossVerdictTarget],
    pub avoided_executor_ids: &'a [String],
    pub project_requirements: &'a ProjectPlacementRequirements,
    pub work_class: PlacementWorkClass,
    pub compiles_rust: bool,
    pub pipe_floor: PipeFloorWork,
    pub publication: Option<PublicationCustody>,
    pub required_peer_features: &'a [PeerFeature],
    pub uses_project_caches: bool,
    pub fenced_spawn: bool,
    pub caller_jobs: [Option<&'a str>; 2],
}

impl<'a> PlacementScope<'a> {
    pub fn of(request: &'a CellRequest) -> Self {
        Self {
            project_id: &request.project_id,
            repository: &request.repository,
            selector: request
                .executor
                .as_ref()
                .filter(|selector| !selector.is_empty()),
            pinned_executor_id: request.pinned_executor_id.as_deref(),
            explicit_executor_name: request.explicit_executor_name.as_deref(),
            resident_executor_id: request.resident_executor_id.as_deref(),
            mobility: request.placement_mobility,
            verdict_platforms: &request.verdict_platforms,
            cross_verdict_targets: &request.cross_verdict_targets,
            avoided_executor_ids: &request.avoided_executor_ids,
            project_requirements: &request.project_requirements,
            work_class: request.placement_work_class,
            compiles_rust: request.command_class.compiles_rust()
                || matches!(
                    acquired_residency_holder(request),
                    Some(ResidencyHolder::Job { .. })
                ),
            pipe_floor: pipe_floor_work(request),
            publication: request.publication,
            required_peer_features: &request.required_peer_features,
            uses_project_caches: request.project_caches.is_some(),
            fenced_spawn: request.fenced_spawn,
            caller_jobs: request_jobs(request),
        }
    }

    pub fn targeted(&self) -> bool {
        self.selector.is_some() || self.pinned_executor_id.is_some()
    }
}

pub fn fence_rejection(
    capabilities: &ExecutorCapabilities,
    scope: PlacementScope<'_>,
) -> Option<PlacementRejectionReason> {
    if scope
        .required_peer_features
        .contains(&cairn_common::executor_protocol::PeerFeature::BucketProjections)
        && !capabilities.isolated_bucket_projections
    {
        return Some(PlacementRejectionReason::BucketProjectionIsolationUnavailable);
    }
    if !scope.fenced_spawn {
        return None;
    }
    capabilities.fence_unavailable.as_ref().map(|reason| {
        PlacementRejectionReason::FenceUnavailable {
            reason: reason.clone(),
        }
    })
}

pub fn peer_protocol_rejection(
    peer: PeerProtocol,
    scope: PlacementScope<'_>,
) -> Option<PlacementRejectionReason> {
    if peer.is_current() {
        return None;
    }
    scope
        .required_peer_features
        .iter()
        .copied()
        .find(|feature| !peer.supports(*feature))
        .map(|feature| PlacementRejectionReason::PeerProtocol {
            speaks: peer.version(),
            needs: feature.since(),
            feature: feature.describe().to_string(),
        })
}

pub fn pipe_floor_work(request: &CellRequest) -> PipeFloorWork {
    PipeFloorWork::of(request.priority, admission_kind(request))
}

pub fn admission_kind(request: &CellRequest) -> CellAdmissionKind {
    cairn_common::executor_protocol::admission_kind_of_attempt(&request.attempt_id)
}

pub fn acquired_residency_holder(request: &CellRequest) -> Option<ResidencyHolder> {
    (request.attempt_id == RESIDENCY_ACQUIRE_ATTEMPT_ID)
        .then(|| ResidencyHolder::parse_storage_key(&request.command))
        .flatten()
}

pub fn request_jobs(request: &CellRequest) -> [Option<&str>; 2] {
    [
        request.requesting_job_id.as_deref(),
        request
            .owner
            .as_ref()
            .and_then(|owner| owner.job_id.as_deref()),
    ]
}

pub fn projects_serve(projects_served: &[String], project_id: &str) -> bool {
    projects_served.is_empty() || projects_served.iter().any(|project| project == project_id)
}

pub struct CandidateFacts<'a> {
    pub executor_id: &'a str,
    pub advertised_at_unix_ms: u64,
    pub capabilities: &'a ExecutorCapabilities,
    pub isolation: Option<&'a EffectivePublishIsolation>,
    pub role: MachineRole,
    pub publish_kinds: &'a [PublicationKind],
    pub preparation_refusals: &'a HashMap<String, PreparationRefusal>,
    pub learned_repositories: &'a crate::learned_requirements::LearnedRepositories,
    pub colocated: bool,
    pub peer: PeerProtocol,
}

pub(crate) fn explicit_only_rejection(
    executor_id: &str,
    scope: PlacementScope<'_>,
    executor_name: impl FnOnce() -> String,
) -> Option<PlacementRejectionReason> {
    if scope.publication.is_some() {
        return Some(PlacementRejectionReason::RoleExcluded {
            role: MachineRole::ExplicitOnly,
            work_class: scope.work_class,
            publication_leg: true,
        });
    }
    let name = executor_name();
    let authorized = matches!(
        scope.work_class,
        PlacementWorkClass::AgentSessions
            | PlacementWorkClass::WriteChecks
            | PlacementWorkClass::ReviewChecks
    ) && (scope.resident_executor_id == Some(executor_id)
        || scope
            .explicit_executor_name
            .is_some_and(|wanted| executor_names_match(wanted, &name)));
    let named_dev = scope.work_class == PlacementWorkClass::DevInstances
        && scope.mobility == PlacementMobility::SpillEligible
        && scope
            .explicit_executor_name
            .is_some_and(|wanted| executor_names_match(wanted, &name));
    (!(authorized || named_dev))
        .then_some(PlacementRejectionReason::ExplicitExecutorRequired { name })
}

pub const POSIX_DEFAULT_REQUESTED: &str =
    "linux or macos (Windows runs only work that names `os: windows` or the machine)";

pub fn posix_default_rejection(
    os: &str,
    executor_id: &str,
    colocated: bool,
    scope: PlacementScope<'_>,
) -> Option<PlacementRejectionReason> {
    let opted_in = colocated
        || scope
            .selector
            .is_some_and(|selector| selector.os.is_some() || selector.name.is_some())
        || scope.explicit_executor_name.is_some()
        || !scope.verdict_platforms.is_empty()
        || scope.pinned_executor_id == Some(executor_id)
        || scope.resident_executor_id == Some(executor_id);
    (!opted_in && os.eq_ignore_ascii_case("windows")).then(|| {
        PlacementRejectionReason::SelectorMismatch {
            requested: POSIX_DEFAULT_REQUESTED.to_string(),
        }
    })
}

pub fn structural_candidate_rejection(
    facts: CandidateFacts<'_>,
    scope: PlacementScope<'_>,
    now_unix_ms: u64,
    executor_name: impl Fn() -> String,
) -> Option<PlacementRejectionReason> {
    let pinned_here = scope.pinned_executor_id == Some(facts.executor_id);
    let role_rejection = publication_role_rejection(
        facts.role,
        PublicationIsolation {
            raw: facts.capabilities.publish_isolation.as_ref(),
            effective: facts.isolation,
        },
        facts.publish_kinds,
        scope.publication,
        scope.work_class,
        pinned_here,
        now_unix_ms,
    );
    let role_rejection = match role_rejection {
        Some(PlacementRejectionReason::RoleExcluded {
            publication_leg: false,
            ..
        }) if facts.role == MachineRole::ExplicitOnly => {
            explicit_only_rejection(facts.executor_id, scope, &executor_name)
        }
        reason => reason,
    };
    if let Some(reason) = role_rejection {
        Some(reason)
    } else if scope.selector.is_some_and(|selector| {
        selector_shortfall(
            facts.capabilities,
            facts.advertised_at_unix_ms,
            executor_name,
            selector,
        )
        .is_some()
    }) {
        Some(PlacementRejectionReason::SelectorMismatch {
            requested: scope
                .selector
                .map(|selector| selector.describe())
                .unwrap_or_default(),
        })
    } else if let Some(reason) = fence_rejection(facts.capabilities, scope) {
        Some(reason)
    } else if !admits_verdict_platform(
        scope.verdict_platforms,
        scope.cross_verdict_targets,
        facts.capabilities,
    ) {
        Some(PlacementRejectionReason::UntrustedVerdictPlatform {
            os: facts.capabilities.os.clone(),
            arch: facts.capabilities.arch.clone(),
            trusted: scope.verdict_platforms.to_vec(),
        })
    } else if let Some(reason) = posix_default_rejection(
        &facts.capabilities.os,
        facts.executor_id,
        facts.colocated,
        scope,
    ) {
        Some(reason)
    } else if scope
        .pinned_executor_id
        .is_some_and(|id| id != facts.executor_id)
    {
        Some(PlacementRejectionReason::PinMismatch {
            pinned_executor_id: scope.pinned_executor_id.unwrap_or_default().to_string(),
        })
    } else if !facts.colocated
        && !projects_serve(&facts.capabilities.projects_served, scope.project_id)
    {
        Some(PlacementRejectionReason::ProjectUnavailable {
            project_id: scope.project_id.to_string(),
        })
    } else if let Some(reason) = setup_toolchain_deficiency(
        facts.capabilities,
        scope.project_id,
        scope.project_requirements,
    ) {
        Some(reason)
    } else if let Some(reason) = github_credential_deficiency(
        facts.capabilities,
        scope.project_id,
        scope.project_requirements,
        facts.learned_repositories,
    ) {
        Some(reason)
    } else if let Some(refusal) = applicable_refusal(
        facts.preparation_refusals,
        scope.project_id,
        scope.repository,
        scope.project_requirements,
    ) {
        Some(refused(refusal))
    } else if let Some(reason) = build_prerequisite_deficiency(
        facts.capabilities,
        scope.project_id,
        scope.project_requirements,
        scope.selector,
        scope.compiles_rust,
    ) {
        Some(reason)
    } else if !scope.targeted() && !facts.colocated && !scope.mobility.may_spill() {
        Some(PlacementRejectionReason::NotColocated)
    } else if !facts.colocated && !repository_is_transferable(scope.repository) {
        Some(PlacementRejectionReason::RepositoryNotTransferable {
            locator: repository_locator_name(scope.repository).into(),
        })
    } else {
        // WHY: A pin cannot bypass the protocol capability check.
        peer_protocol_rejection(facts.peer, scope).or_else(|| {
            (scope.uses_project_caches && !facts.capabilities.os.eq_ignore_ascii_case("macos"))
                .then(|| PlacementRejectionReason::FenceUnavailable {
                    reason: "the platform cannot keep canonical project cache roots private".into(),
                })
        })
    }
}

pub const OFFER_COOLDOWN_BASE_MS: u64 = 60_000;
pub const OFFER_COOLDOWN_CAP_MS: u64 = 300_000;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OfferSilence {
    pub strikes: u32,
    pub answer_timeout_ms: u64,
    pub since_unix_ms: u64,
    pub until_unix_ms: u64,
}

impl OfferSilence {
    pub fn after(
        previous: Option<Self>,
        now_unix_ms: u64,
        answer_timeout_ms: u64,
        base_ms: u64,
    ) -> Self {
        let strikes = previous.map_or(1, |previous| previous.strikes.saturating_add(1));
        Self {
            strikes,
            answer_timeout_ms,
            since_unix_ms: now_unix_ms,
            until_unix_ms: now_unix_ms.saturating_add(offer_cooldown_ms(strikes, base_ms)),
        }
    }

    pub fn holds_at(&self, now_unix_ms: u64) -> bool {
        now_unix_ms < self.until_unix_ms
    }

    pub fn rejection(&self) -> PlacementRejectionReason {
        PlacementRejectionReason::OfferUnanswered {
            strikes: self.strikes,
            answer_timeout_ms: self.answer_timeout_ms,
            since_unix_ms: self.since_unix_ms,
            until_unix_ms: self.until_unix_ms,
        }
    }
}

pub fn offer_cooldown_ms(strikes: u32, base_ms: u64) -> u64 {
    let cap_ms = OFFER_COOLDOWN_CAP_MS / OFFER_COOLDOWN_BASE_MS * base_ms;
    let doublings = strikes.saturating_sub(1).min(16);
    base_ms.saturating_mul(1 << doublings).min(cap_ms)
}

pub fn pipe_health_assessment(
    evidence: Option<&PipeHealth>,
    now_unix_ms: u64,
) -> cairn_common::pipe_health::PipeHealthAssessment {
    match evidence {
        Some(evidence) => evidence.assess(now_unix_ms),
        None => cairn_common::pipe_health::PipeHealthAssessment::not_reported(
            "this executor posted no fresh-pipe evidence",
        ),
    }
}

pub fn pipe_health_rejection(
    evidence: Option<&PipeHealth>,
    work: PipeFloorWork,
    now_unix_ms: u64,
) -> Option<PlacementRejectionReason> {
    let assessment = pipe_health_assessment(evidence, now_unix_ms);
    (!assessment.admits_work(work)).then_some(PlacementRejectionReason::PipeDegraded { assessment })
}

pub struct LiveCandidateFacts<'a> {
    pub executor_id: &'a str,
    pub build_volume: Option<&'a BuildVolumeReport>,
    pub pipe_health: Option<&'a PipeHealth>,
    pub offer_silence: Option<OfferSilence>,
    pub offer_probe_pending: bool,
}

pub fn live_candidate_rejection(
    facts: LiveCandidateFacts<'_>,
    scope: PlacementScope<'_>,
    now_unix_ms: u64,
    drain: impl FnOnce() -> Option<PlacementRejectionReason>,
    lease: impl FnOnce() -> Option<PlacementRejectionReason>,
    connection_closed: impl FnOnce() -> bool,
    link_judgement: impl FnOnce() -> link_clock::LinkJudgement,
) -> Option<PlacementRejectionReason> {
    let pinned_here = scope.pinned_executor_id == Some(facts.executor_id);
    if let Some(reason) = drain().or_else(lease) {
        Some(reason)
    } else if let Some(volume) = facts
        .build_volume
        .filter(|volume| volume.is_absent())
        .filter(|_| needs_build_volume(scope.repository))
    {
        Some(PlacementRejectionReason::BuildVolumeAbsent {
            path: volume.root.clone(),
        })
    } else if let Some(reason) =
        pipe_health_rejection(facts.pipe_health, scope.pipe_floor, now_unix_ms)
    {
        Some(reason)
    } else if scope
        .avoided_executor_ids
        .iter()
        .any(|id| id == facts.executor_id)
    {
        Some(PlacementRejectionReason::AvoidedInfrastructure)
    } else if connection_closed() {
        Some(PlacementRejectionReason::ConnectionClosed)
    } else if let Some(silence) = facts.offer_silence.filter(|silence| {
        !pinned_here && (silence.holds_at(now_unix_ms) || facts.offer_probe_pending)
    }) {
        Some(silence.rejection())
    } else {
        match link_judgement() {
            link_clock::LinkJudgement::Fresh => None,
            link_clock::LinkJudgement::PeerSilent { silence_ms } => {
                Some(PlacementRejectionReason::ConnectionStale {
                    silence_ms,
                    stale_after_ms: EXECUTOR_PROGRESS_FRESHNESS_MS,
                })
            }
            link_clock::LinkJudgement::JudgeAbsent {
                reader_silence_ms,
                ingest_phase,
                ingest_age_ms,
            } => Some(PlacementRejectionReason::RunnerNotListening {
                reader_silence_ms,
                ingest_phase: ingest_phase.as_str().to_string(),
                ingest_age_ms,
            }),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn capabilities_with_cores(logical_cores: usize) -> ExecutorCapabilities {
    ExecutorCapabilities {
        cross_linux_targets: Vec::new(),
        os: "macos".into(),
        arch: "aarch64".into(),
        logical_cores,
        concurrency_capacity: None,
        toolchains: Vec::new(),
        projects_served: Vec::new(),
        disk_budget_bytes: None,
        memory_budget_bytes: None,
        sandbox: None,
        toolchain_detection: None,
        build_prerequisites: None,
        containment: None,
        page_call_programs: None,
        github_credential: None,
        publish_isolation: None,
        windows_isolation: None,
        machine_services: Vec::new(),
        credential_floor_service_residents: false,
        resident_output_end: false,
        terminal_command_hold: false,
        service_recovery: false,
        service_bounds: None,
        command_cgroups: None,
        fence_unavailable: None,
        isolated_bucket_projections: false,
        memory_limited_cargo_jobs: false,
        external_program_residents: false,
        node: None,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_the_credential_floor_is_waived() {
        use crate::testing::capable_and_floored_evidence;

        let (_, floored) = capable_and_floored_evidence();
        let selector = ExecutorSelector {
            requires_macos_nested_sandbox_write: true,
            ..ExecutorSelector::default()
        };
        let mut capabilities = capabilities_with_cores(8);
        capabilities.sandbox = Some(floored.clone());
        assert_eq!(
            nested_sandbox_fit(&capabilities, &selector),
            NestedSandboxFit::Waivable
        );
        assert!(!matches_sandbox_capability(&capabilities, &selector));

        for launcher in [
            cairn_common::executor_protocol::SandboxLauncherClass::ConfinedDescendant,
            cairn_common::executor_protocol::SandboxLauncherClass::Unknown,
        ] {
            let mut evidence = floored.clone();
            evidence
                .nested_sandbox_write_context
                .as_mut()
                .unwrap()
                .launcher = launcher;
            capabilities.sandbox = Some(evidence);
            assert_eq!(
                nested_sandbox_fit(&capabilities, &selector),
                NestedSandboxFit::Refused,
                "{launcher:?}"
            );
        }
        let mut unfloored = floored.clone();
        unfloored
            .nested_sandbox_write_context
            .as_mut()
            .unwrap()
            .credential_floor_sha256 = None;
        capabilities.sandbox = Some(unfloored);
        assert_eq!(
            nested_sandbox_fit(&capabilities, &selector),
            NestedSandboxFit::Refused
        );
        let mut contextless = floored;
        contextless.nested_sandbox_write_context = None;
        capabilities.sandbox = Some(contextless);
        assert_eq!(
            nested_sandbox_fit(&capabilities, &selector),
            NestedSandboxFit::Refused
        );
    }

    #[test]
    fn the_journal_replaces_readings_but_not_structural_reasons() {
        use crate::testing::NOW;
        use cairn_common::executor_protocol::DeclineReason;

        let row = |id: &str, reason| PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_name: id.into(),
            executor_id: id.into(),
            reason,
        };
        let declined = |id: &str| {
            row(
                id,
                PlacementRejectionReason::Declined {
                    reason: DeclineReason::Disk,
                    detail: Some("sweep in flight".into()),
                    declined_at_unix_ms: NOW,
                },
            )
        };
        let rows = account_from_journal(
            vec![
                row(
                    "stale",
                    PlacementRejectionReason::ConnectionStale {
                        silence_ms: 120_000,
                        stale_after_ms: 30_000,
                    },
                ),
                row("drained", PlacementRejectionReason::Drained),
            ],
            &[declined("stale"), declined("drained"), declined("gone")],
        );
        assert!(matches!(
            rows[0].reason,
            PlacementRejectionReason::Declined { .. }
        ));
        assert!(matches!(rows[1].reason, PlacementRejectionReason::Drained));
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2].executor_id, "gone");
    }

    use super::*;
    use cairn_common::executor_protocol::ResourceReservation;

    #[test]
    fn check_batch_with_partial_profile_coverage_has_no_estimate() {
        let aggregate = aggregate_batch_learned_estimates(&[
            Some(cairn_common::executor_protocol::LearnedResourceEstimate {
                sample_count: 2,
                upper_duration_ms: Some(600),
                upper_peak_rss_bytes: Some(400),
                upper_disk_growth_bytes: None,
            }),
            None,
        ]);
        assert_eq!(aggregate, None);
    }

    #[test]
    fn a_page_call_program_the_probe_did_not_run_is_refused_by_name() {
        use cairn_common::executor_protocol::PageCallProgramEvidence;
        let mut capabilities = capabilities_with_cores(8);
        let selector = ExecutorSelector {
            page_call_programs: vec!["python3".into()],
            ..ExecutorSelector::default()
        };
        capabilities.page_call_programs = Some(vec![PageCallProgramEvidence {
            program: "python3".into(),
            passed: false,
            resolved: Some("/usr/bin/python3".into()),
            detail: "exited 1 under the page-call policy: Permission denied".into(),
        }]);
        capabilities.page_call_programs.as_mut().unwrap()[0].passed = true;
        assert_eq!(capabilities.page_call_program_shortfall("python3"), None);
        assert!(!selector.is_empty());
    }

    #[test]
    fn measured_nested_sandbox_capability_controls_only_sensitive_placement() {
        let selector = ExecutorSelector {
            requires_macos_nested_sandbox_write: true,
            ..ExecutorSelector::default()
        };
        let mut capabilities = capabilities_with_cores(8);

        assert!(
            !matches_sandbox_capability(&capabilities, &selector),
            "an old or incapable macOS executor must not receive sandbox-sensitive work"
        );
        assert!(
            matches_sandbox_capability(&capabilities, &ExecutorSelector::default()),
            "ordinary work remains placeable"
        );

        let mut evidence = SandboxCapabilityEvidence {
            cairn_sandboxed_marker: false,
            nested_sandbox_write_available: true,
            nested_sandbox_write_detail: "live probe succeeded".into(),
            nested_sandbox_write_context: None,
            violation_recovery: None,
        };
        capabilities.sandbox = Some(evidence.clone());
        assert!(!matches_sandbox_capability(&capabilities, &selector));

        let context = cairn_common::executor_protocol::NestedSandboxProbeContext {
            launcher: cairn_common::executor_protocol::SandboxLauncherClass::Unconfined,
            credential_floor_sha256: None,
            outer_profile_sha256: None,
            fingerprint: Some("f".into()),
            measured_at_unix_ms: 1,
        };
        evidence.nested_sandbox_write_context = Some(context.clone());
        capabilities.sandbox = Some(evidence.clone());
        assert!(matches_sandbox_capability(&capabilities, &selector));

        let floored = SandboxCapabilityEvidence {
            cairn_sandboxed_marker: false,
            nested_sandbox_write_available: false,
            nested_sandbox_write_detail:
                "outer profile inherited: a confined process cannot apply a second profile".into(),
            nested_sandbox_write_context: Some(
                cairn_common::executor_protocol::NestedSandboxProbeContext {
                    credential_floor_sha256: Some("floor".into()),
                    outer_profile_sha256: Some("outer".into()),
                    ..context
                },
            ),
            violation_recovery: None,
        };
        capabilities.sandbox = Some(floored.clone());
        assert!(!matches_sandbox_capability(&capabilities, &selector));
        assert!(
            matches_sandbox_capability(&capabilities, &ExecutorSelector::default()),
            "an incapable machine still takes work that does not need the capability"
        );
    }

    #[test]
    fn whole_machine_demand_resolves_to_the_entire_budget_of_its_executor() {
        let whole_machine = ResourceReservation::WHOLE_MACHINE_CONCURRENCY;
        for logical_cores in [0, 1, 12] {
            let capabilities = capabilities_with_cores(logical_cores);
            let resolved = clamp_declared_concurrency(
                whole_machine,
                &crate::reservation_plan::PricingFacts::from(&capabilities),
            );
            assert_eq!(
                resolved,
                capabilities.admission_concurrency_budget(),
                "a whole-machine lane must consume the complete budget of a \
                     {logical_cores}-core executor, leaving no room beside it"
            );
            assert!(
                resolved >= 2,
                "the budget floor is two, so a one-core host cannot resolve to one"
            );
        }
    }

    #[test]
    fn colocated_whole_machine_demand_uses_advertised_effective_capacity() {
        let mut capabilities = capabilities_with_cores(16);
        capabilities.concurrency_capacity = Some(
            cairn_common::executor_protocol::executor_cpu_budget(16, true),
        );
        assert_eq!(
            clamp_declared_concurrency(
                ResourceReservation::WHOLE_MACHINE_CONCURRENCY,
                &crate::reservation_plan::PricingFacts::from(&capabilities),
            ),
            14
        );
    }
}

#[cfg(test)]
mod eligibility_policy_tests {

    #[test]
    fn offer_cooldowns_double_per_strike_and_stop_at_the_cap() {
        use crate::eligibility::{offer_cooldown_ms, OfferSilence, OFFER_COOLDOWN_BASE_MS};
        let base = OFFER_COOLDOWN_BASE_MS;
        assert_eq!(
            [1, 2, 3, 4, 40].map(|strikes| offer_cooldown_ms(strikes, base)),
            [60_000, 120_000, 240_000, 300_000, 300_000]
        );
        let first = OfferSilence::after(None, 1_000, 10_000, base);
        let second = OfferSilence::after(Some(first), 70_000, 10_000, base);
        assert_eq!((first.strikes, first.until_unix_ms), (1, 61_000));
        assert_eq!((second.strikes, second.until_unix_ms), (2, 190_000));
    }
}

#[cfg(test)]
mod peer_contract_tests {
    use super::*;
    use crate::testing::batch_envelope;

    fn containment_capabilities(
        containment: Option<cairn_common::executor_protocol::ContainmentObservations>,
    ) -> ExecutorCapabilities {
        ExecutorCapabilities {
            cross_linux_targets: Vec::new(),
            os: "macos".into(),
            arch: "aarch64".into(),
            logical_cores: 8,
            concurrency_capacity: None,
            toolchains: Vec::new(),
            projects_served: Vec::new(),
            disk_budget_bytes: None,
            memory_budget_bytes: None,
            sandbox: None,
            toolchain_detection: None,
            build_prerequisites: None,
            containment,
            page_call_programs: None,
            github_credential: None,
            publish_isolation: None,
            windows_isolation: None,
            machine_services: Vec::new(),
            credential_floor_service_residents: false,
            resident_output_end: false,
            terminal_command_hold: false,
            service_recovery: false,
            service_bounds: None,
            command_cgroups: None,
            fence_unavailable: None,
            isolated_bucket_projections: false,
            memory_limited_cargo_jobs: false,
            external_program_residents: false,
            node: None,
        }
    }

    #[test]
    fn bucket_projection_needs_both_wire_support_and_host_isolation() {
        let mut request = crate::testing::targeted_request("macos");
        request.fenced_spawn = true;
        request.required_peer_features = vec![PeerFeature::BucketProjections];
        let scope = PlacementScope::of(&request);
        let mut capabilities = containment_capabilities(None);

        assert!(peer_protocol_rejection(PeerProtocol::accept(222).unwrap(), scope).is_some());
        assert!(peer_protocol_rejection(PeerProtocol::accept(223).unwrap(), scope).is_none());
        let refusal = fence_rejection(&capabilities, scope).unwrap();
        assert_eq!(
            refusal.describe(),
            "this executor cannot isolate bucket projections from sibling cells; use an executor with measured projection isolation or cairn bucket get"
        );
        capabilities.isolated_bucket_projections = true;
        assert!(fence_rejection(&capabilities, scope).is_none());

        capabilities.isolated_bucket_projections = false;
        request.required_peer_features.clear();
        assert!(fence_rejection(&capabilities, PlacementScope::of(&request)).is_none());
    }

    #[test]
    fn an_executor_without_containment_reporting_is_refused_in_its_own_terms() {
        use cairn_common::executor_protocol::EdgeId;
        let selector = ExecutorSelector {
            containment: Some(batch_envelope(EdgeId::BatchSpawnFilesystemConfined)),
            ..ExecutorSelector::default()
        };
        containment_deficiency(&containment_capabilities(None), &selector)
            .expect("an unreporting executor cannot satisfy an envelope");
    }
}

#[cfg(test)]
mod rejection_log_tests {
    use super::*;

    #[test]
    fn a_placement_rejection_line_names_its_attempt_and_summarizes_repeats() {
        let rejection = PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_name: "mac".into(),
            executor_id: "mac-id".into(),
            reason: PlacementRejectionReason::Drained,
        };
        let mut log = PlacementRejectionLog::default();
        let start = std::time::Instant::now();
        let key = || ("req".to_string(), "mac-id".to_string());
        let line = || placement_rejection_line("req", "att", &rejection);
        let json = serde_json::to_string(&rejection).unwrap();
        assert_eq!(
            log.note(start, key(), "drained").unwrap().line(&line()),
            format!("placement rejection request_id=req attempt_id=att rejection={json}")
        );
        assert!(log
            .note(start + Duration::from_secs(1), key(), "drained")
            .is_none());
        assert_eq!(
            log.note(
                start + PLACEMENT_REJECTION_REPORT_INTERVAL,
                key(),
                "drained"
            )
            .unwrap()
            .line(&line()),
            format!(
                "placement rejection request_id=req attempt_id=att rejection={json} \
                 (1 identical attempts suppressed)"
            )
        );
    }

    #[test]
    fn structural_filters_log_at_debug_and_operational_blocks_at_warn() {
        const GIB: u64 = 1 << 30;
        use cairn_common::executor_protocol::{
            MachineMeasurement, MachineRole, PlacementWorkClass,
        };
        use cairn_common::wire_vocabulary::MeasurementGap;

        let row = |reason| PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_name: "m".into(),
            executor_id: "m".into(),
            reason,
        };
        let level = |reason| crate::eligibility::placement_rejection_log_level(&row(reason));
        for structural in [
            PlacementRejectionReason::ExplicitExecutorRequired { name: "m".into() },
            PlacementRejectionReason::SelectorMismatch {
                requested: "os=macos".into(),
            },
            PlacementRejectionReason::PinMismatch {
                pinned_executor_id: "other".into(),
            },
            PlacementRejectionReason::RoleExcluded {
                role: MachineRole::BuildsOnly,
                work_class: PlacementWorkClass::ReviewChecks,
                publication_leg: false,
            },
            PlacementRejectionReason::UntrustedVerdictPlatform {
                os: "windows".into(),
                arch: "x86_64".into(),
                trusted: vec!["linux".into()],
            },
            PlacementRejectionReason::NotColocated,
            PlacementRejectionReason::AvoidedInfrastructure,
        ] {
            assert_eq!(
                level(structural.clone()),
                log::Level::Debug,
                "{structural:?}"
            );
        }
        for operational in [
            PlacementRejectionReason::Drained,
            PlacementRejectionReason::ConnectionStale {
                silence_ms: 120_000,
                stale_after_ms: 30_000,
            },
            PlacementRejectionReason::TelemetryGap {
                measurement: MachineMeasurement::Memory,
                gap: MeasurementGap::NotSampled,
            },
            PlacementRejectionReason::InsufficientMemory {
                required_bytes: 8 * GIB,
                available_bytes: GIB,
            },
        ] {
            assert_eq!(
                level(operational.clone()),
                log::Level::Warn,
                "{operational:?}"
            );
        }
    }
}
