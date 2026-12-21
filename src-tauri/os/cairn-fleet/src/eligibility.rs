use crate::{link_clock, publishers::EffectivePublishIsolation};
use crate::{
    preparation::{applicable_refusal, refused, PreparationRefusal},
    queue, unix_time_ms,
};
use cairn_common::executor_protocol::{
    executor_names_match, CellRequest, ExecutorCapabilities, ExecutorSelector, MachineRole,
    PeerFeature, PeerProtocol, PlacementMobility, PlacementReadings, PlacementRejection,
    PlacementRejectionReason, PlacementWorkClass, ProjectCapability, ProjectPlacementRequirements,
    PublicationCustody, PublicationKind, PublishIsolationEvidence, PublishIsolationVerdict,
    RepositoryLocator, ResidencyHolder, SandboxCapabilityEvidence,
    PUBLISH_ISOLATION_STALE_AFTER_MS, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use cairn_common::executor_protocol::{
    needs_build_volume, BuildVolumeReport, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::pipe_health::PipeHealth;
use cairn_common::{pipe_health::PipeFloorWork, wire_vocabulary::CellAdmissionKind};
use std::collections::HashMap;
use std::time::Duration;

/// Five minutes, matching the grace an executor gives an owner that stopped
/// answering before reclaiming its cell: the two are the same judgement made
/// from opposite sides of the link, and they should not disagree about how long
/// silence takes to mean absence.
pub const ENVIRONMENT_LEASE_GRACE_MS: u64 = 5 * 60 * 1000;

/// The opening of every refusal caused by a project config that cannot be
/// loaded. The surface that renders a refusal leads with this sentence, not
/// with its environment framing, because the fault is a file in the
/// repository rather than any machine.
pub const PROJECT_CONFIG_REFUSAL: &str =
    "this project's .cairn/config.yaml refuses every execution in the project";

/// The refusal for a project whose canonical execution policy cannot be
/// loaded: every batch, check lane, and terminal in the project is refused
/// until the file loads, so the sentence says that before it says why.
pub fn project_config_refusal(error: &str) -> String {
    format!(
        "{PROJECT_CONFIG_REFUSAL} until it loads, because {error}. Fix or revert the file, \
         or run a Cairn build that understands it"
    )
}

pub struct PublicationIsolation<'a> {
    pub raw: Option<&'a PublishIsolationEvidence>,
    pub effective: Option<&'a EffectivePublishIsolation>,
}

/// Publication eligibility over the facts the runner reads, so a caller asking before a
/// request exists (the publication actor choosing a target's builders) gets
/// placement's own answer and its own words.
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

/// Why a publisher may not take a leg of `kind`: it was enrolled to publish
/// other kinds. Only a `publishOnly` machine has kinds; every other role is
/// judged by the role clause alone.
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

/// Why a machine may not hold the release secret, or `None` when it may: it
/// is a `publishOnly` executor whose isolation probe measured PASS no longer
/// than [`PUBLISH_ISOLATION_STALE_AFTER_MS`] ago. Unmeasured is a refusal,
/// never a pass (tenet 1441), and that includes a publisher whose first probe
/// has not returned.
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

/// The machines a pass passed over because the work cannot run there, each
/// with its reason, or `None` when memory kept the work off no machine.
/// What main's cadence lane for an unobserved tip is told about the machines
/// whose freed room it takes first, by public name.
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

/// Logged placement rejections, keyed by request and machine.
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

/// How long an unchanged rejection goes between log lines.
pub const PLACEMENT_REJECTION_REPORT_INTERVAL: Duration = Duration::from_secs(60);

/// The log line for one machine's rejection of one placement attempt, before
/// any repeat summary is appended.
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

/// How loudly the placement sink logs one rejection.
///
/// A `Declined` row restates a machine's answer that the decline handler has
/// already logged, at INFO the first time and DEBUG after. A parked request
/// is re-placed on every posted state, and each placement records every
/// standing decline again, so logging those rows at WARN would repeat the
/// same sentence every few seconds for as long as a hold lasts. The
/// placement record and the queue journal keep them either way. A `Held` row
/// is the same answer read from posted state before it was asked, restated on
/// every pass for as long as the condition lasts.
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
        // A standing fact about the machine and the project, restated on every
        // placement for as long as it holds; the refusal itself was logged
        // at WARN when it was recorded, and the placement record keeps it.
        PlacementRejectionReason::PreparationToolchainMissing { .. }
        | PlacementRejectionReason::PreparationRefused { .. }
        | PlacementRejectionReason::BuildPrerequisitesMissing { .. }
        | PlacementRejectionReason::GithubCredentialMissing { .. }
        | PlacementRejectionReason::NotPublishEligible { .. }
        | PlacementRejectionReason::FenceUnavailable { .. } => log::Level::Info,
        _ => log::Level::Warn,
    }
}

/// A recorded decline as the placement rejection every surface renders.
pub fn declined_rejection(decline: &queue::EntryDecline) -> PlacementRejectionReason {
    PlacementRejectionReason::Declined {
        reason: decline.reason,
        detail: decline.detail.clone(),
        declined_at_unix_ms: decline.at_unix_ms,
    }
}

/// Whether a rejection is the runner's own reading of a machine at the moment
/// a refusal is composed — its link's silence, its telemetry's age or absence,
/// a fit judged from those readings, a hold read off posted state — or an
/// earlier decline. Any of these yields to the last decline the machine
/// actually answered for this request. A structural reason (role, drain,
/// selector, project, preparation) is a fact about the machine and the work
/// that no answer changes, and it stands.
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

/// A refusal's per-machine rows with each machine's own last answer leading.
///
/// `journal` is the request's declines, one per machine, superseded ones
/// included: a machine that declined, posted state, and then went quiet is
/// still the machine that declined. Without this a refusal names whatever the
/// admission view reads when it is composed (a link silent for two minutes, a
/// CPU sample past its bound) while the placement journal for the same request
/// says the machine declined on disk, and a reader chases a runner restart
/// that never happened. A machine the journal names that the rows do not is
/// appended, so a decliner that has since detached is still accounted for.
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

/// The decline rows of a refusal as one trailing sentence, or nothing.
///
/// Leads with a space so a caller can splice it between two sentences.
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

/// The three readings placement decides on, as this machine last reported them.
pub fn placement_readings(
    machine: &cairn_common::executor_protocol::MachineTelemetry,
) -> PlacementReadings {
    PlacementReadings {
        cpu: machine.cpu.clone(),
        memory: machine.memory.clone(),
        volume: machine.volume.clone(),
    }
}

/// Whether this repository can be recreated on a machine that does not already
/// hold it. A colocated path is addressable through the object plane; a checkout
/// that already exists somewhere is that machine's, and nowhere else's.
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

/// Resolve a declared concurrency demand against the executor that will run it.
///
/// Whole-machine demand is declared as saturation because a submitter cannot
/// know which executor will be chosen, so the clamp is what makes such a
/// declaration schedulable at all. It resolves to the executor's entire
/// admission budget — the same number that executor admits against, via
/// [`ExecutorCapabilities::admission_concurrency_budget`] — so the lane both
/// always fits and leaves no headroom beside it. Deriving the budget here
/// independently is what previously let an exclusive lane share a small host.
pub fn clamp_declared_concurrency(declared: u32, capabilities: &ExecutorCapabilities) -> u32 {
    declared.min(capabilities.admission_concurrency_budget())
}

/// Whether a rejection is something to wait for rather than a reason to
/// refuse: a capable machine's "not yet" (its own decline, or a posted
/// condition its admission would decline on), a drain the runner holds that
/// ends without anyone acting on the work (the self-update rollout's hold ends
/// when the machine returns on the runner's build), or room a model resident
/// holds, which placement evicts for the work once the resident is idle.
///
/// An operator's drain is not one. Only an operator ends it, so work it refuses
/// is told so at once rather than parked on a decision nobody is making. A
/// whole-machine lease is: it ends on release, revocation, its holder ending
/// or its expiry.
pub fn waits_on_machine(reason: &PlacementRejectionReason) -> bool {
    if let PlacementRejectionReason::TelemetryStale {
        age_ms,
        stale_after_ms,
        ..
    } = reason
    {
        // A stopped sampler may recover, but an indefinitely blind fleet is not
        // a wait with an end. Use the same recovery window as link absence.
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

/// The toolchains a project's setup invokes that this machine does not
/// advertise, as a rejection, or `None` when it advertises them all.
///
/// A toolchain no probe has finished measuring is not missing: setup is what
/// needs it, and a setup that then fails for want of it is learned as a
/// [`PlacementRejectionReason::PreparationRefused`] with its evidence (tenet
/// 951). Refusing on a probe that timed out would turn a slow host into an
/// absent tool (tenet 302).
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

/// Work refused on a machine that measured itself without a usable GitHub
/// credential, when the project requires one. A machine that has not measured
/// (an older executor, or a probe that could not tell) is not refused: the
/// gate turns on for each machine as it measures, and the check classifier
/// stores an unmeasured machine's credential-less fetch as infrastructure.
pub fn github_credential_deficiency(
    capabilities: &ExecutorCapabilities,
    project_id: &str,
    requirements: &ProjectPlacementRequirements,
) -> Option<PlacementRejectionReason> {
    if !requirements
        .capabilities
        .contains(&ProjectCapability::GithubCredential)
    {
        return None;
    }
    let reason = capabilities.github_credential.as_ref()?.absent_reason()?;
    Some(PlacementRejectionReason::GithubCredentialMissing {
        project_id: project_id.to_string(),
        reason: reason.to_string(),
    })
}

/// Rust work refused on a machine whose attach-time prerequisite verdict reads
/// MISSING, when the project declares the script that verdict came from.
///
/// Rust work is whatever needs `rust`, by the work's own selector or by the
/// project's setup, or `compiles_rust` work ([`PlacementScope::compiles_rust`]).
/// `Unchecked` and an absent verdict gate nothing, since
/// nothing is known, and that includes a `Missing` from a probe that could not
/// run its script (`BuildPrerequisiteCheck::effective_status`); a project that
/// does not declare the script is described by nothing the probe measured.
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

/// The part of a selector one machine fails.
pub enum SelectorShortfall {
    Name {
        wanted: String,
    },
    Platform {
        wanted: String,
    },
    /// Required toolchains the machine does not advertise, and the probe state
    /// of each where the machine reported one. A lane that names a toolchain
    /// needs it verified, so a probe that never completed refuses too, but
    /// says so rather than reading as an absence.
    Toolchains {
        missing: Vec<String>,
        states: Vec<String>,
    },
    /// The sentence [`nested_sandbox_shortfall`] states.
    NestedSandbox(String),
    /// The edge [`containment_deficiency`] names.
    Containment(String),
    /// A program a page-call batch runs that this machine's page-call probe
    /// did not run, in the sentence
    /// [`ExecutorCapabilities::page_call_program_shortfall`] states.
    PageCallProgram(String),
    /// The machine has sent no evidence at all for a capability the selector
    /// needs measured. Distinct from evidence that reads absent: the colocated
    /// executor runs its host probes after its first Ready, so for the first
    /// seconds after every attach this is a wait, not a deficiency. An
    /// executor too old to send the evidence reads the same way, which is why
    /// the age is named: seconds is a probe in flight, hours is not.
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

/// The first part of `selector` this machine fails, or `None` when it
/// satisfies all of it. The one definition of a selector match:
/// [`matches_selector`] is this being `None`, so a refusal's explanation of
/// why a machine was passed over cannot disagree with the decision that
/// passed it over.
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
    if let Some(wanted) = selector
        .os
        .as_deref()
        .filter(|wanted| !wanted.eq_ignore_ascii_case(&capabilities.os))
    {
        return Some(SelectorShortfall::Platform {
            wanted: wanted.to_string(),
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
    // Asked after containment, because the program evidence is current only
    // while the page-call edges are: their fingerprint covers every program's
    // real path and digest.
    selector
        .page_call_programs
        .iter()
        .find_map(|program| capabilities.page_call_program_shortfall(program))
        .map(SelectorShortfall::PageCallProgram)
}

/// Why a macOS machine whose sandbox evidence is in hand cannot take a check
/// lane that applies its own nested Seatbelt profile, as one clause a refusal
/// can name the machine with.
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

/// Why this machine cannot take a workload envelope, or `None` if it can.
///
/// Deliberately separate from [`matches_sandbox_capability`]: that answers
/// whether a machine can *run sandbox-exercising tests*, which is a different
/// question from whether a workload is contained while it runs. Folding them
/// would read as consolidation and behave as a regression.
///
/// A machine that reports no matrix at all is refused with its own reason. "This
/// executor predates containment reporting" and "this machine measured the edge
/// and it is ambient" send an operator to entirely different places, and a
/// single "not contained" verdict would erase that difference.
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

/// Whether a machine satisfies the nested-Seatbelt part of a selector.
pub fn matches_sandbox_capability(
    capabilities: &ExecutorCapabilities,
    selector: &ExecutorSelector,
) -> bool {
    nested_sandbox_fit(capabilities, selector) == NestedSandboxFit::Satisfied
}

/// How one machine meets a selector's nested-Seatbelt requirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NestedSandboxFit {
    /// The selector asks nothing of it, the machine is not a Mac, or its
    /// check lanes measured a nested write on the check-lane path.
    Satisfied,
    /// A Mac whose check lanes are refused nesting by the operator credential
    /// floor alone. Eligible, but taken only when nothing that satisfies the
    /// requirement could take the work ([`nested_sandbox_preference`]), with
    /// the waiver on the record. Retired by cairn/6339.
    Waivable,
    /// Any other Mac: no evidence, evidence measured from the executor's own
    /// process, or a refusal the floor does not explain.
    Refused,
}

/// Only a measurement taken on the check-lane path counts: one taken from the
/// executor's own process is how a machine whose lanes all exited 71 kept
/// receiving them (cairn/5316).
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

/// The nested-Seatbelt fact as a refusal inventory states it: the state, not
/// the probe's detail. On a Mac under the credential floor that detail lists
/// every Cairn home and credential file the floor covers, which belongs on the
/// machine's own page (cairn://executors/<name>), not in every refusal.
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

/// The facts about a piece of work that decide which machines could
/// structurally take it.
///
/// Borrowed from a [`CellRequest`] at placement, and stated directly by a caller
/// that asks the same question before a request exists. An occupancy forecast is
/// exactly that caller: it must read only the machines the work could land on,
/// and "could land on" has to be the one relation placement uses or the two
/// answers drift — a forecast scoped more loosely than placement predicts relief
/// from a machine the work will never reach (CAIRN-3429).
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
    /// Machines this work must not land on because a check it carries is
    /// infrastructure-suppressed on that machine's current environment. Where
    /// the work may NOT go is a third half of the same placement question the
    /// selector and the trusted platforms ask.
    pub avoided_executor_ids: &'a [String],
    /// What the project's setup and build need of any machine that would
    /// host this work, whether or not the work's own selector asks for it.
    pub project_requirements: &'a ProjectPlacementRequirements,
    /// The class of work asking, which a machine's role accepts or refuses.
    pub work_class: PlacementWorkClass,
    /// Whether the work compiles the project's Rust whatever its selector
    /// names: its command is a cargo build, test or lint, or it is a job's
    /// execution environment, whose shells and terminals are where an agent
    /// builds. An unpinned `bun run test:rust` selects nothing and runs in
    /// that environment, so without this a machine that cannot build the
    /// project got both (cairn/5909).
    pub compiles_rust: bool,
    /// What the work asks of a machine's fresh-pipe floor: an agent's short
    /// command passes recovery hysteresis, anything that stays does not. The
    /// executor applies the same classification, so placement never rejects
    /// what the machine would take.
    pub pipe_floor: PipeFloorWork,
    /// Set for a publication leg, which placement offers by role
    /// ([`MachineRole::takes_publication_legs`]) rather than by class, and
    /// only to a measured publisher when it carries the release secret.
    pub publication: Option<PublicationCustody>,
    /// What the work needs of its executor's protocol
    /// ([`CellRequest::required_peer_features`]); an older executor that
    /// lacks one is waited out rather than offered the work.
    pub required_peer_features: &'a [PeerFeature],
    pub uses_project_caches: bool,
    /// Whether the work spawns under a fence profile
    /// ([`CellRequest::fenced_spawn`]); a machine that reported it cannot
    /// fence is never offered it.
    pub fenced_spawn: bool,
    /// The jobs the work is attributed to ([`request_jobs`]):
    /// a leased machine admits it only when one is in the holder's family.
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

    /// Whether the work named where it must run, by machine or by platform.
    /// Targeted work is not held to the colocated default, because naming a
    /// machine IS the permission to leave home.
    pub fn targeted(&self) -> bool {
        self.selector.is_some() || self.pinned_executor_id.is_some()
    }
}

/// Why this machine cannot take fenced work, or `None`: the work spawns
/// under a fence profile and the machine reported it cannot apply one. A fact
/// about the machine's kernel, so it binds a pin and an explicit name alike:
/// offered, the work could only fail at spawn.
pub fn fence_rejection(
    capabilities: &ExecutorCapabilities,
    scope: PlacementScope<'_>,
) -> Option<PlacementRejectionReason> {
    if !scope.fenced_spawn {
        return None;
    }
    capabilities.fence_unavailable.as_ref().map(|reason| {
        PlacementRejectionReason::FenceUnavailable {
            reason: reason.clone(),
        }
    })
}

/// Why an executor older than this runner cannot take this work, or `None`:
/// the first feature the work relies on that the executor's protocol
/// predates. The runner does not budget or run an older executor by that
/// version's old meaning; it places only work whose meaning both versions
/// share there, and waits for the update for the rest.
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
        .chain(
            scope
                .uses_project_caches
                .then_some(PeerFeature::ProjectCaches),
        )
        .find(|feature| !peer.supports(*feature))
        .map(|feature| PlacementRejectionReason::PeerProtocol {
            speaks: peer.version(),
            needs: feature.since(),
            feature: feature.describe().to_string(),
        })
}

/// The holder an acquisition request places, read back from the request
/// the runner builds: its attempt marks an acquisition
/// and its command is the holder's storage key.
/// A placement request as the fresh-pipe floor classifies it. An acquisition
/// rides placement as a request too, and is a residency, never a command.
pub fn pipe_floor_work(request: &CellRequest) -> PipeFloorWork {
    PipeFloorWork::of(request.priority, admission_kind(request))
}

/// What a placement request asks the machine to admit: an acquisition is a
/// residency, everything else a command. Its offer carries the same kind.
pub fn admission_kind(request: &CellRequest) -> CellAdmissionKind {
    cairn_common::executor_protocol::admission_kind_of_attempt(&request.attempt_id)
}

pub fn acquired_residency_holder(request: &CellRequest) -> Option<ResidencyHolder> {
    (request.attempt_id == RESIDENCY_ACQUIRE_ATTEMPT_ID)
        .then(|| ResidencyHolder::parse_storage_key(&request.command))
        .flatten()
}

/// Whether `class` is a check lane. A check lane is never the holder's work:
/// the holder's own write and review checks route elsewhere, or wait.
/// The jobs a request is attributed to: its requesting job and its owner's
/// job, both stamped by the runner from the caller, never from a payload.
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
        // First, so a machine that is wrong for this class says so rather than
        // reporting a drain or a stale link that could clear on its own. It
        // binds the colocated machine and an explicit selector alike; only a
        // residency pin is exempt, as for a drain, so work already resident
        // there when the role changed may finish.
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
        // Ahead of every hold for the role's reason: a machine the work named
        // itself out of can never run it, and reporting its drain or update
        // hold instead makes it a machine to wait for. A macOS-only pass then
        // waited on a Linux machine's executor update rather than taking the
        // only Mac at the clamp (cairn/5731).
        Some(PlacementRejectionReason::SelectorMismatch {
            requested: scope
                .selector
                .map(|selector| selector.describe())
                .unwrap_or_default(),
        })
    } else if let Some(reason) = fence_rejection(facts.capabilities, scope) {
        // Beside the selector: a machine that cannot fence can never run this
        // work, so reporting a drain or an update hold would make it a machine
        // to wait for, and a name or a pin would only see it fail at spawn.
        Some(reason)
    } else if !scope.verdict_platforms.is_empty()
        && !scope
            .verdict_platforms
            .iter()
            .any(|platform| platform.eq_ignore_ascii_case(&facts.capabilities.os))
    {
        // The same: a platform this verdict does not count from is not one
        // the work will ever wait for.
        Some(PlacementRejectionReason::UntrustedVerdictPlatform {
            os: facts.capabilities.os.clone(),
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
        // Ahead of every hold for the selector's reason: a machine the pin
        // excludes can never run the work, and reporting its drain or update
        // hold instead makes it a machine to wait for. A batch waiting for room
        // on its own home then read as waiting on another machine's executor
        // update (cairn/6382).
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
        // Every cell for the project runs its setup before the first command,
        // so this holds whatever the work itself asked for — and for a pin as
        // well: pinned work would fail at preparation, and a refusal that
        // names the cause is the better answer.
        Some(reason)
    } else if let Some(reason) = github_credential_deficiency(
        facts.capabilities,
        scope.project_id,
        scope.project_requirements,
    ) {
        // Not exempt for a pin either, for the same reason: pinned work would
        // fail at its first private fetch.
        Some(reason)
    } else if let Some(refusal) = applicable_refusal(
        facts.preparation_refusals,
        scope.project_id,
        scope.repository,
        scope.project_requirements,
    ) {
        // Only for work that will run this setup: a live checkout never
        // prepares, and a refusal recorded under another setup says nothing
        // about this one.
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
        // Untargeted work that has not been declared mobile stays on the
        // machine holding the runner's own checkout. Absence of a selector is
        // not permission to move.
        Some(PlacementRejectionReason::NotColocated)
    } else if !facts.colocated && !repository_is_transferable(scope.repository) {
        // A checkout that already exists on one machine cannot be recreated
        // from managed objects on another.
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

/// How long a machine is first passed over after leaving an offer unanswered.
/// Each further miss in a row doubles it, up to [`OFFER_COOLDOWN_CAP_MS`].
pub const OFFER_COOLDOWN_BASE_MS: u64 = 60_000;
pub const OFFER_COOLDOWN_CAP_MS: u64 = 300_000;
/// A machine passed over for leaving offers unanswered on its current link.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OfferSilence {
    /// Misses in a row on this link, none answered since.
    pub strikes: u32,
    pub answer_timeout_ms: u64,
    pub since_unix_ms: u64,
    pub until_unix_ms: u64,
}

impl OfferSilence {
    /// The cooldown a miss at `now_unix_ms` earns after `previous`.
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

/// `base_ms` doubled for each strike after the first, capped at five times
/// the base (with the real base, [`OFFER_COOLDOWN_CAP_MS`]).
pub fn offer_cooldown_ms(strikes: u32, base_ms: u64) -> u64 {
    let cap_ms = OFFER_COOLDOWN_CAP_MS / OFFER_COOLDOWN_BASE_MS * base_ms;
    let doublings = strikes.saturating_sub(1).min(16);
    base_ms.saturating_mul(1 << doublings).min(cap_ms)
}

/// This machine's fresh-pipe floor, assessed against the runner's clock now.
///
/// A machine that posted no evidence (an executor that predates the probe, or
/// one that has not sampled yet) is a named gap and admits; so does every
/// platform the floor does not apply to. Neither is ever read as healthy.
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
    // Rollout drains can spare resident work; machine-wide leases never do.
    if let Some(reason) = drain().or_else(lease) {
        Some(reason)
    } else if let Some(volume) = facts
        .build_volume
        .filter(|volume| volume.is_absent())
        .filter(|_| needs_build_volume(scope.repository))
    {
        // The machine says the volume it keeps cells on is not mounted. Like
        // a drain this is filtered, not offered and failed: another machine
        // taking the work records nothing against this one. Unlike a drain it
        // binds a residency pin too, because the pinned cell is on that very
        // volume; the work is refused at once with the reason rather than
        // offered to a machine that can only decline it.
        Some(PlacementRejectionReason::BuildVolumeAbsent {
            path: volume.root.clone(),
        })
    } else if let Some(reason) =
        pipe_health_rejection(facts.pipe_health, scope.pipe_floor, now_unix_ms)
    {
        // Binds every pin, a residency's included, and an explicit name: a
        // process started there may block forever on its first pipe write, so
        // a pin is not a safety override. Movable work goes to a machine whose
        // pipes are healthy; work that cannot leave this one waits the floor
        // out (see `survey_candidates`).
        Some(reason)
    } else if scope
        .avoided_executor_ids
        .iter()
        .any(|id| id == facts.executor_id)
    {
        // A check this work carries has spent its retry budget on this machine's
        // current environment. No fallback and no override: suppression that can
        // be overridden by a later placement decision is advisory, and a kill
        // switch may not be advisory. The machine remains eligible for every
        // other check.
        Some(PlacementRejectionReason::AvoidedInfrastructure)
    } else if connection_closed() {
        Some(PlacementRejectionReason::ConnectionClosed)
    } else if let Some(silence) = facts.offer_silence.filter(|silence| {
        !pinned_here && (silence.holds_at(now_unix_ms) || facts.offer_probe_pending)
    }) {
        // The machine left an offer unanswered on this link. Movable work
        // goes elsewhere until the cooldown ends, and then while the one
        // probe sent there is out; pinned work has nowhere else to go, so it
        // is offered and pays the answer bound if need be.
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
            // Not a statement about the machine: the runner's reader for this
            // link is not running, so it cannot know. Placement still passes
            // the machine over for now, because nothing sent there would be
            // heard either, and says whose fault the gap is.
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
