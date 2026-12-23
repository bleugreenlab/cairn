use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::{
    ExecutorIdentity, PeerFeature, PeerProtocol, WindowsExecutorInventory, WindowsIsolationSample,
    WindowsOwnerGap, WindowsPrivilegeVerdict, WindowsProcessClaim, WindowsProcessInstance,
    WINDOWS_ISOLATION_MAX_PROCESSES, WINDOWS_ISOLATION_POLICY_VERSION,
};

use std::sync::Arc;

use cairn_common::executor_protocol::{
    BuildPrerequisiteStatus, EnrolledRemote, ExecutorHealthSnapshot, FleetPublisher, MachineRole,
};
use tokio::sync::watch;

#[derive(Clone)]
pub struct PublisherChanges(Arc<watch::Sender<u64>>);

impl Default for PublisherChanges {
    fn default() -> Self {
        Self(Arc::new(watch::channel(0).0))
    }
}

impl PublisherChanges {
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.0.subscribe()
    }

    pub fn bump(&self) {
        self.0.send_modify(|count| *count = count.wrapping_add(1));
    }
}

pub fn fleet_publishers<'a>(
    attached: impl IntoIterator<Item = &'a ExecutorHealthSnapshot>,
    enrolled: &[EnrolledRemote],
    hosts: &HashMap<String, String>,
    now_unix_ms: u64,
) -> Vec<FleetPublisher> {
    let attached: Vec<&ExecutorHealthSnapshot> = attached.into_iter().collect();
    let name_of = |executor_id: &str| {
        attached
            .iter()
            .find(|health| health.identity.executor_id == executor_id)
            .map(|health| health.public_name.clone())
            .or_else(|| {
                enrolled
                    .iter()
                    .find(|remote| remote.executor_id == executor_id)
                    .map(|remote| remote.name.clone())
            })
            .unwrap_or_else(|| executor_id.to_string())
    };
    let mut publishers: Vec<FleetPublisher> = attached
        .iter()
        .filter(|health| health.role == MachineRole::PublishOnly)
        .map(|health| {
            (
                health.identity.executor_id.clone(),
                health.public_name.clone(),
                not_ready(health, now_unix_ms),
            )
        })
        .chain(
            enrolled
                .iter()
                .filter(|remote| remote.role == MachineRole::PublishOnly)
                .map(|remote| {
                    (
                        remote.executor_id.clone(),
                        remote.name.clone(),
                        Some("not attached".to_string()),
                    )
                }),
        )
        .map(|(executor_id, name, not_ready)| {
            let host_executor_id = hosts.get(&executor_id).cloned();
            FleetPublisher {
                host_name: host_executor_id.as_deref().map(name_of),
                host_executor_id,
                executor_id,
                name,
                not_ready,
            }
        })
        .collect();
    publishers.sort_by(|a, b| a.name.cmp(&b.name));
    publishers
}

fn not_ready(health: &ExecutorHealthSnapshot, now_unix_ms: u64) -> Option<String> {
    let capabilities = &health.advertisement.capabilities;
    let refusal = match health.effective_publish_isolation.as_ref() {
        Some(EffectivePublishIsolation::Refused(why)) => Some(why.clone()),
        Some(
            EffectivePublishIsolation::LocalPass | EffectivePublishIsolation::WindowsCrossCheckPass,
        ) => None,
        None => crate::eligibility::publisher_ineligibility(
            health.role,
            capabilities.publish_isolation.as_ref(),
            now_unix_ms,
        ),
    };
    if let Some(why) = refusal {
        return Some(why);
    }
    capabilities
        .build_prerequisites
        .as_ref()
        .filter(|check| check.effective_status() == BuildPrerequisiteStatus::Missing)
        .map(|_| "build prerequisites MISSING".to_string())
}

pub const WINDOWS_INVENTORY_FRESH_MS: u64 = 30_000;
pub const WINDOWS_TOKEN_FRESH_MS: u64 = 60_000;

pub use cairn_common::executor_protocol::EffectivePublishIsolation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowsEvidenceReceipt {
    pub received_at: Instant,
    pub received_at_unix_ms: u64,
    pub observed_at_unix_ms: u64,
}

impl WindowsEvidenceReceipt {
    pub fn expiry(self, measured: u64, limit_ms: u64) -> Option<Instant> {
        if measured == 0 {
            return None;
        }
        let sender_age = self.observed_at_unix_ms.checked_sub(measured)?;
        let remaining = limit_ms.checked_sub(sender_age)?;
        self.received_at
            .checked_add(Duration::from_millis(remaining))
    }

    fn fresh(self, measured: u64, now: Instant, limit_ms: u64) -> bool {
        now >= self.received_at
            && self
                .expiry(measured, limit_ms)
                .is_some_and(|expiry| now < expiry)
    }
}

pub struct ReceivedWindowsSample<'a> {
    pub principal: &'a ExecutorIdentity,
    pub generation: u64,
    pub receipt: WindowsEvidenceReceipt,
    pub sample: &'a WindowsIsolationSample,
}

pub struct PublisherPeer<'a> {
    pub principal: &'a ExecutorIdentity,
    pub generation: u64,
    pub protocol: PeerProtocol,
    pub attached: bool,
    pub evidence: Option<ReceivedWindowsSample<'a>>,
}

pub fn windows_owner_gap_refusal(
    publisher_id: &str,
    grouped_enrollments: &BTreeMap<String, String>,
    peers: &BTreeMap<&str, PublisherPeer<'_>>,
    gap: &WindowsOwnerGap,
    now: Instant,
) -> Option<String> {
    corroborate(publisher_id, grouped_enrollments, peers, gap, now).err()
}

fn corroborate(
    publisher_id: &str,
    grouped_enrollments: &BTreeMap<String, String>,
    peers: &BTreeMap<&str, PublisherPeer<'_>>,
    gap: &WindowsOwnerGap,
    now: Instant,
) -> Result<(), String> {
    let host = grouped_enrollments
        .get(publisher_id)
        .filter(|host| !host.is_empty())
        .ok_or_else(|| format!("{publisher_id} has no enrolled host grouping"))?;
    if gap.policy_version != WINDOWS_ISOLATION_POLICY_VERSION || gap.other_executor_pids.is_empty()
    {
        return Err("unrecognized or empty Windows owner-gap evidence".into());
    }
    let observed = inventory_set(&gap.inventory)?;
    if !observed.iter().any(|process| process.pid == gap.self_pid) {
        return Err(format!(
            "pid {} is absent from the probe inventory",
            gap.self_pid
        ));
    }
    let mut gap_pids = BTreeSet::new();
    for pid in &gap.other_executor_pids {
        if *pid == gap.self_pid
            || !gap_pids.insert(*pid)
            || !observed.iter().any(|process| process.pid == *pid)
        {
            return Err(format!("invalid owner-gap pid {pid}"));
        }
    }

    let mut claims: BTreeMap<
        WindowsProcessInstance,
        Vec<(&ReceivedWindowsSample<'_>, &WindowsProcessClaim)>,
    > = BTreeMap::new();
    for (id, _) in grouped_enrollments
        .iter()
        .filter(|(_, group)| *group == host)
    {
        let peer = peers
            .get(id.as_str())
            .ok_or_else(|| format!("{id} is detached"))?;
        if !peer.attached {
            return Err(format!("{id} is detached or its link is stale"));
        }
        if !peer
            .protocol
            .supports(PeerFeature::WindowsPublisherCorroboration)
        {
            return Err(format!(
                "{id} uses {}, without Windows corroboration",
                peer.protocol
            ));
        }
        let evidence = peer
            .evidence
            .as_ref()
            .ok_or_else(|| format!("{id} has no Windows process claims"))?;
        let sample = evidence.sample;
        if peer.principal.executor_id != *id
            || peer.generation != evidence.generation
            || peer.principal != evidence.principal
        {
            return Err(format!("{id} has conflicting link identity"));
        }
        if sample.policy_version != WINDOWS_ISOLATION_POLICY_VERSION {
            return Err(format!(
                "{id} reported unknown Windows isolation policy {}",
                sample.policy_version
            ));
        }
        if sample.inventory.boot_id != gap.inventory.boot_id {
            return Err(format!("{id} reported a different Windows boot"));
        }
        if id == publisher_id {
            if !evidence
                .receipt
                .fresh(sample.measured_at_unix_ms, now, WINDOWS_INVENTORY_FRESH_MS)
            {
                return Err(format!("{id} has no fresh native inventory"));
            }
            let current = inventory_set(&sample.inventory)?;
            if current != observed || sample.daemon.instance.pid != gap.self_pid {
                let pid = current
                    .symmetric_difference(&observed)
                    .next()
                    .map_or(gap.self_pid, |process| process.pid);
                return Err(format!(
                    "pid {pid} changed since the isolation probe; re-probe required"
                ));
            }
        }
        for claim in std::iter::once(&sample.daemon).chain(sample.supervisor.as_ref()) {
            if !observed.contains(&claim.instance) {
                return Err(format!(
                    "pid {} claimed by {} at {} is not the observed process instance",
                    claim.instance.pid, id, evidence.receipt.received_at_unix_ms
                ));
            }
            claims
                .entry(claim.instance)
                .or_default()
                .push((evidence, claim));
        }
    }

    for process in &observed {
        match claims.get(process).map(Vec::as_slice) {
            Some([_]) => {}
            Some(duplicate) => {
                let sources = duplicate
                    .iter()
                    .map(|(source, _)| {
                        format!(
                            "{} at {}",
                            source.principal.executor_id, source.receipt.received_at_unix_ms
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(format!(
                    "pid {} has multiple claims: {sources}",
                    process.pid
                ));
            }
            None => {
                return Err(format!(
                    "pid {} has no same-host enrolled claimant",
                    process.pid
                ))
            }
        }
    }
    for (process, entries) in claims {
        let (source, claim) = entries[0];
        let principal = &source.principal.executor_id;
        let receipt = source.receipt.received_at_unix_ms;
        if !source
            .receipt
            .fresh(claim.measured_at_unix_ms, now, WINDOWS_TOKEN_FRESH_MS)
        {
            return Err(format!(
                "pid {} claim by {principal} at {receipt} is stale or has an invalid timestamp",
                process.pid
            ));
        }
        match claim.token {
            WindowsPrivilegeVerdict::CannotEscalate => {}
            WindowsPrivilegeVerdict::CanEscalate => {
                return Err(format!(
                    "pid {} CAN escalate according to {principal} at {receipt}",
                    process.pid
                ))
            }
            WindowsPrivilegeVerdict::Unmeasured => {
                return Err(format!(
                    "pid {} is unmeasured by {principal} at {receipt}",
                    process.pid
                ))
            }
        }
    }
    Ok(())
}

const _: () = {
    use cairn_common::executor_protocol::{
        WINDOWS_ISOLATION_SAMPLE_BUDGET_MS as BUDGET,
        WINDOWS_ISOLATION_SAMPLE_INTERVAL_MS as INTERVAL,
    };
    assert!(WINDOWS_INVENTORY_FRESH_MS > INTERVAL + 2 * BUDGET);
    assert!(WINDOWS_TOKEN_FRESH_MS > 2 * INTERVAL + 3 * BUDGET);
};

fn inventory_set(
    inventory: &WindowsExecutorInventory,
) -> Result<BTreeSet<WindowsProcessInstance>, String> {
    if inventory.processes.is_empty() || inventory.processes.len() > WINDOWS_ISOLATION_MAX_PROCESSES
    {
        return Err("invalid native Windows inventory size".into());
    }
    let boot =
        uuid::Uuid::parse_str(&inventory.boot_id).map_err(|_| "invalid Windows boot identifier")?;
    if boot.is_nil() || boot.to_string() != inventory.boot_id {
        return Err("invalid Windows boot identifier".into());
    }
    let mut pids = BTreeSet::new();
    let mut processes = BTreeSet::new();
    for process in &inventory.processes {
        if process.pid == 0 || process.creation_filetime == 0 || !pids.insert(process.pid) {
            return Err(format!(
                "invalid or duplicate pid {} in native Windows inventory",
                process.pid
            ));
        }
        processes.insert(*process);
    }
    Ok(processes)
}

pub fn effective_publish_isolation(
    entry: &crate::connection::ExecutorConnectionState,
    peers: &std::collections::HashMap<String, crate::connection::ExecutorConnectionState>,
    grouped_enrollments: &BTreeMap<String, String>,
    now: u64,
) -> EffectivePublishIsolation {
    use cairn_common::executor_protocol::{
        ExecutorHealthStatus, MachineRole, PublishIsolationVerdict,
        PUBLISH_ISOLATION_STALE_AFTER_MS,
    };

    let capabilities = &entry.advertisement.capabilities;
    let evidence = capabilities.publish_isolation.as_ref();
    let Some(refusal) =
        crate::eligibility::publisher_ineligibility(entry.machine_role, evidence, now)
    else {
        return EffectivePublishIsolation::LocalPass;
    };
    let Some(evidence) = evidence else {
        return EffectivePublishIsolation::Refused(refusal);
    };
    let Some(gap) = evidence.windows_owner_gap.as_ref() else {
        return EffectivePublishIsolation::Refused(refusal);
    };
    if entry.machine_role != MachineRole::PublishOnly
        || !capabilities.os.eq_ignore_ascii_case("windows")
        || !matches!(evidence.verdict, PublishIsolationVerdict::Unmeasured { .. })
    {
        return EffectivePublishIsolation::Refused(refusal);
    }
    let monotonic_now = Instant::now();
    if !entry.windows_probe_received_at.is_some_and(|receipt| {
        receipt.fresh(
            evidence.measured_at_unix_ms,
            monotonic_now,
            PUBLISH_ISOLATION_STALE_AFTER_MS,
        )
    }) {
        return EffectivePublishIsolation::Refused("Windows isolation probe is stale".into());
    }
    let peers = peers
        .iter()
        .map(|(id, peer)| {
            let evidence = peer.windows_sample_received_at.and_then(|receipt| {
                let sample = peer.advertisement.capabilities.windows_isolation.as_ref()?;
                Some(ReceivedWindowsSample {
                    principal: &peer.identity,
                    generation: peer.generation,
                    receipt,
                    sample,
                })
            });
            let attached = !peer.sender.is_closed()
                && peer
                    .advertisement
                    .capabilities
                    .os
                    .eq_ignore_ascii_case("windows")
                && crate::health_snapshot::executor_link_status(
                    &peer.link_clock,
                    &peer.advertisement,
                    now,
                ) == ExecutorHealthStatus::Online;
            (
                id.as_str(),
                PublisherPeer {
                    principal: &peer.identity,
                    generation: peer.generation,
                    protocol: peer.peer_protocol,
                    attached,
                    evidence,
                },
            )
        })
        .collect();
    match windows_owner_gap_refusal(
        &entry.identity.executor_id,
        grouped_enrollments,
        &peers,
        gap,
        monotonic_now,
    ) {
        None => EffectivePublishIsolation::WindowsCrossCheckPass,
        Some(why) => {
            EffectivePublishIsolation::Refused(format!("Windows same-host cross-check: {why}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_000_000;
    const BOOT: &str = "7ce406fa-921d-4bb5-b0f3-aa7a30c675fc";

    #[test]
    fn sample_freshness_uses_elapsed_time_not_clock_agreement() {
        let observed = NOW + 700_000;
        let start = Instant::now();
        let receipt = WindowsEvidenceReceipt {
            received_at: start,
            received_at_unix_ms: NOW,
            observed_at_unix_ms: observed,
        };
        assert!(receipt.fresh(
            observed - 8_000,
            start + Duration::from_secs(18),
            WINDOWS_INVENTORY_FRESH_MS
        ));
        assert!(!receipt.fresh(
            observed - 8_000,
            start + Duration::from_secs(22),
            WINDOWS_INVENTORY_FRESH_MS
        ));
        assert!(!receipt.fresh(observed + 1, start, WINDOWS_INVENTORY_FRESH_MS));
    }

    fn identity(id: &str) -> ExecutorIdentity {
        ExecutorIdentity {
            device_id: format!("device-{id}"),
            executor_id: id.into(),
            display_name: id.into(),
        }
    }

    fn claim(pid: u32) -> WindowsProcessClaim {
        WindowsProcessClaim {
            instance: WindowsProcessInstance {
                pid,
                creation_filetime: 1_000_000_031 + u64::from(pid),
            },
            token: WindowsPrivilegeVerdict::CannotEscalate,
            measured_at_unix_ms: NOW - 10,
        }
    }

    fn sample(pid: u32) -> WindowsIsolationSample {
        WindowsIsolationSample {
            policy_version: WINDOWS_ISOLATION_POLICY_VERSION,
            measured_at_unix_ms: NOW - 10,
            inventory: WindowsExecutorInventory {
                boot_id: BOOT.into(),
                processes: (1..=3).map(|pid| claim(pid).instance).collect(),
            },
            daemon: claim(pid),
            supervisor: None,
        }
    }

    fn peer<'a>(
        principal: &'a ExecutorIdentity,
        sample: &'a WindowsIsolationSample,
    ) -> PublisherPeer<'a> {
        PublisherPeer {
            principal,
            generation: 7,
            protocol: PeerProtocol::CURRENT,
            attached: true,
            evidence: Some(ReceivedWindowsSample {
                principal,
                generation: 7,
                receipt: WindowsEvidenceReceipt {
                    received_at: Instant::now(),
                    received_at_unix_ms: NOW - 1,
                    observed_at_unix_ms: NOW - 1,
                },
                sample,
            }),
        }
    }

    #[test]
    fn only_current_unique_nonescalating_same_host_process_claims_corroborate() {
        let publisher_id = identity("publisher");
        let general_id = identity("general");
        let extra_id = identity("extra");
        let mut publisher = sample(1);
        publisher.supervisor = Some(claim(2));
        let gap = WindowsOwnerGap {
            policy_version: WINDOWS_ISOLATION_POLICY_VERSION,
            self_pid: 1,
            other_executor_pids: vec![3],
            inventory: publisher.inventory.clone(),
        };
        for (case, expected) in [
            ("clean", None),
            ("other host", Some("pid 3 has no")),
            ("unenrolled", Some("pid 3 has no")),
            ("ungrouped publisher", Some("has no enrolled host")),
            ("old", Some("without Windows corroboration")),
            ("no sample", Some("no Windows process claims")),
            ("stale token", Some("stale or has an invalid timestamp")),
            ("expired inventory", Some("no fresh native inventory")),
            ("detached", Some("detached")),
            ("replaced", Some("conflicting link identity")),
            ("old boot", Some("different Windows boot")),
            ("unknown policy", Some("unknown Windows isolation policy")),
            ("duplicate", Some("pid 3 has multiple claims")),
            ("pid reuse", Some("not the observed process instance")),
            ("extra process", Some("not the observed process instance")),
            ("missing process", Some("pid 2 has no")),
            ("inventory changed", Some("re-probe required")),
            ("escalating", Some("pid 3 CAN escalate")),
            ("unmeasured", Some("pid 3 is unmeasured")),
        ] {
            let mut publisher = publisher.clone();
            let mut general = sample(3);
            let mut extra = sample(3);
            extra.daemon.token = WindowsPrivilegeVerdict::CanEscalate;
            let mut hosts = BTreeMap::from([
                ("publisher".to_string(), "host".to_string()),
                ("general".to_string(), "host".to_string()),
            ]);
            match case {
                "other host" => {
                    hosts.insert("general".into(), "other".into());
                }
                "unenrolled" => {
                    hosts.remove("general");
                }
                "ungrouped publisher" => {
                    hosts.remove("publisher");
                }
                "stale token" => {
                    general.daemon.measured_at_unix_ms = (NOW - 1) - WINDOWS_TOKEN_FRESH_MS
                }
                "expired inventory" => {
                    publisher.measured_at_unix_ms = (NOW - 1) - WINDOWS_INVENTORY_FRESH_MS
                }
                "old boot" => {
                    general.inventory.boot_id = "1ce406fa-921d-4bb5-b0f3-aa7a30c675fc".into()
                }
                "unknown policy" => general.policy_version += 1,
                "pid reuse" => general.daemon.instance.creation_filetime += 1,
                "extra process" => general.supervisor = Some(claim(4)),
                "missing process" => publisher.supervisor = None,
                "inventory changed" => publisher.inventory.processes.push(claim(4).instance),
                "escalating" => general.daemon.token = WindowsPrivilegeVerdict::CanEscalate,
                "unmeasured" => general.daemon.token = WindowsPrivilegeVerdict::Unmeasured,
                "duplicate" => {
                    hosts.insert("extra".into(), "host".into());
                }
                _ => {}
            }
            let mut general = peer(&general_id, &general);
            match case {
                "old" => {
                    general.protocol =
                        PeerProtocol::accept(PeerFeature::WindowsPublisherCorroboration.since() - 1)
                            .unwrap()
                }
                "no sample" => general.evidence = None,
                "detached" => general.attached = false,
                "replaced" => general.generation += 1,
                _ => {}
            }
            let peers = BTreeMap::from([
                ("publisher", peer(&publisher_id, &publisher)),
                ("general", general),
                ("extra", peer(&extra_id, &extra)),
            ]);
            let actual =
                windows_owner_gap_refusal("publisher", &hosts, &peers, &gap, Instant::now());
            match expected {
                None => assert_eq!(actual, None, "{case}"),
                Some(expected) => assert!(
                    actual
                        .as_deref()
                        .is_some_and(|reason| reason.contains(expected)),
                    "{case}: {actual:?}"
                ),
            }
        }
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn publisher_changes(&self) -> watch::Receiver<u64> {
        self.publisher_changes.subscribe()
    }

    pub fn update_publisher_hosts(&self, config: &cairn_config::fleet::FleetConfig) -> bool {
        let groups = config.enrolled_host_identities();
        let changed = {
            let mut current = self.windows_publish_hosts.lock().unwrap();
            let changed = *current != groups;
            *current = groups;
            changed
        };
        *self.publisher_hosts.lock().unwrap() = config.publisher_hosts().into_iter().collect();
        self.publisher_changes.bump();
        changed
    }

    pub fn publisher_hosts(&self) -> HashMap<String, String> {
        self.publisher_hosts.lock().unwrap().clone()
    }

    pub fn windows_publisher_facts_posted(
        &self,
        executor_id: &str,
        post: impl Fn(&str) + Clone + Send + 'static,
    ) {
        use cairn_common::executor_protocol::PUBLISH_ISOLATION_STALE_AFTER_MS;
        let (publishers, expiries) = {
            let connections = self.connections.lock();
            let groups = self.windows_publish_hosts.lock().unwrap();
            let Some(host) = groups.get(executor_id) else {
                return;
            };
            let publishers = groups
                .iter()
                .filter(|(_, group)| *group == host)
                .filter_map(|(id, _)| {
                    connections
                        .get(id)
                        .filter(|entry| entry.machine_role == MachineRole::PublishOnly)
                        .map(|_| id.clone())
                })
                .collect::<Vec<_>>();
            let mut expiries = Vec::new();
            if let Some(entry) = connections.get(executor_id) {
                if entry.machine_role == MachineRole::PublishOnly {
                    if let (Some(probe), Some(receipt)) = (
                        &entry.advertisement.capabilities.publish_isolation,
                        entry.windows_probe_received_at,
                    ) {
                        expiries.extend(
                            receipt.expiry(
                                probe.measured_at_unix_ms,
                                PUBLISH_ISOLATION_STALE_AFTER_MS,
                            ),
                        );
                    }
                }
                if let (Some(sample), Some(receipt)) = (
                    &entry.advertisement.capabilities.windows_isolation,
                    entry.windows_sample_received_at,
                ) {
                    if entry.machine_role == MachineRole::PublishOnly {
                        expiries.extend(
                            receipt.expiry(sample.measured_at_unix_ms, WINDOWS_INVENTORY_FRESH_MS),
                        );
                    }
                    expiries.extend(
                        std::iter::once(&sample.daemon)
                            .chain(sample.supervisor.as_ref())
                            .filter_map(|claim| {
                                receipt.expiry(claim.measured_at_unix_ms, WINDOWS_TOKEN_FRESH_MS)
                            }),
                    );
                }
            }
            (publishers, expiries)
        };
        for id in &publishers {
            post(id);
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if publishers.is_empty() {
            return;
        }
        let now = std::time::Instant::now();
        for expiry in expiries.into_iter().filter(|expiry| *expiry > now) {
            let changes = self.publisher_changes.clone();
            let post = post.clone();
            let publishers = publishers.clone();
            cairn_common::task::spawn_on(&runtime, async move {
                tokio::time::sleep_until(expiry.into()).await;
                changes.bump();
                for id in publishers {
                    post(&id);
                }
            });
        }
    }
}

#[cfg(test)]
mod placement_tests {
    use super::*;
    use crate::{
        candidate_survey::survey_candidates,
        connection::{candidate_rejection, selected_executor, ExecutorConnectionState},
        eligibility::PlacementScope,
        runtime::FleetRuntime,
        testing::{fleet_entry, fleet_entry_at, measured, targeted_request, NOW},
    };
    use cairn_common::executor_protocol::{
        CellRequest, ExecutorMessage, ExecutorSelector, PlacementMobility,
        PlacementRejectionReason, PlacementWorkClass, PublicationCustody, PublicationKind,
        PublishIsolationEvidence, PublishIsolationVerdict, PUBLISH_ISOLATION_STALE_AFTER_MS,
    };
    use cairn_common::wire_vocabulary::CellPriority;
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
    use tokio::sync::mpsc;

    fn busy_home_and_idle_remote(role: MachineRole) -> HashMap<String, ExecutorConnectionState> {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        let (remote_id, mut remote) = fleet_entry("sp1", "linux", 0, &[]);
        measured(&mut local, 0.9, 8_000_000_000, 8_000_000_000);
        measured(&mut remote, 0.05, 64_000_000_000, 800_000_000_000);
        remote.machine_role = role;
        HashMap::from([(local_id, local), (remote_id, remote)])
    }

    fn isolation(verdict: PublishIsolationVerdict, age_ms: u64) -> PublishIsolationEvidence {
        PublishIsolationEvidence {
            verdict,
            measured_at_unix_ms: NOW - age_ms,
            windows_owner_gap: None,
            lines: Vec::new(),
        }
    }

    fn publication_leg(publisher_required: bool) -> CellRequest {
        let mut request = spillable_request();
        request.placement_work_class = PlacementWorkClass::ReviewChecks;
        request.publication = Some(PublicationCustody {
            publisher_required,
            kind: PublicationKind::Executor,
        });
        request
    }

    pub(super) fn spillable_request() -> CellRequest {
        let mut request = targeted_request("linux");
        request.executor = None;
        request.placement_mobility = PlacementMobility::SpillEligible;
        request
    }

    #[test]
    fn a_selected_windows_publisher_loses_custody_when_a_live_peers_claim_expires() {
        for probe_first in [false, true] {
            check_windows_claim_expiry(probe_first);
        }
    }

    fn check_windows_claim_expiry(probe_first: bool) {
        use cairn_common::executor_protocol::{
            EffectivePublishIsolation, PeerProtocol, WindowsExecutorInventory,
            WindowsIsolationSample, WindowsOwnerGap, WindowsPrivilegeVerdict, WindowsProcessClaim,
            WindowsProcessInstance, WorkPolicyStatus, WINDOWS_ISOLATION_POLICY_VERSION,
        };
        let now = crate::unix_time_ms();
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let publisher = WindowsProcessInstance {
            pid: 9,
            creation_filetime: 1234,
        };
        let general = WindowsProcessInstance {
            pid: 17,
            creation_filetime: 5678,
        };
        let inventory = WindowsExecutorInventory {
            boot_id: "7ce406fa-921d-4bb5-b0f3-aa7a30c675fc".into(),
            processes: vec![publisher, general],
        };
        for (id, instance, role) in [
            ("publisher", publisher, MachineRole::PublishOnly),
            ("general", general, MachineRole::General),
        ] {
            let (_, mut entry) = fleet_entry_at(id, "windows", 0, &[], now);
            entry.machine_role = role;
            entry.peer_protocol = PeerProtocol::CURRENT;
            entry.reconcile_work_policy();
            assert!(entry.work_policy.as_mut().unwrap().acknowledge(
                1,
                WorkPolicyStatus::Applied {
                    max_cpu_cores: None,
                    priority_pending: false,
                },
            ));
            let capabilities = &mut Arc::make_mut(&mut entry.advertisement).capabilities;
            capabilities.windows_isolation = Some(WindowsIsolationSample {
                policy_version: WINDOWS_ISOLATION_POLICY_VERSION,
                measured_at_unix_ms: now,
                inventory: inventory.clone(),
                daemon: WindowsProcessClaim {
                    instance,
                    token: WindowsPrivilegeVerdict::CannotEscalate,
                    measured_at_unix_ms: now,
                },
                supervisor: None,
            });
            if role == MachineRole::PublishOnly {
                capabilities.publish_isolation = Some(PublishIsolationEvidence {
                    verdict: PublishIsolationVerdict::Unmeasured {
                        reason: "pid 17 owner unreadable".into(),
                    },
                    measured_at_unix_ms: now,
                    windows_owner_gap: Some(WindowsOwnerGap {
                        policy_version: WINDOWS_ISOLATION_POLICY_VERSION,
                        self_pid: publisher.pid,
                        other_executor_pids: vec![general.pid],
                        inventory: inventory.clone(),
                    }),
                    lines: Vec::new(),
                });
            }
            let mut ad = (*entry.advertisement).clone();
            ad.observed_at_unix_ms = now - 2_000;
            let sample = ad.capabilities.windows_isolation.as_mut().unwrap();
            sample.measured_at_unix_ms = now - 3_000;
            sample.daemon.measured_at_unix_ms = now - 3_000;
            let native = ad.capabilities.windows_isolation.take();
            let probe = ad.capabilities.publish_isolation.take();
            let generation = entry.generation;
            fleet.connections.lock().insert(id.to_string(), entry);
            let post = |ad| {
                assert!(fleet
                    .update_advertisement_with(id, generation, ad, |_| {})
                    .is_some());
            };
            if role == MachineRole::PublishOnly && probe_first {
                ad.observed_at_unix_ms = now;
                ad.capabilities.publish_isolation = probe;
                post(ad.clone());
                ad.observed_at_unix_ms += 1;
                ad.capabilities.windows_isolation = native;
                post(ad.clone());
            } else {
                ad.capabilities.windows_isolation = native;
                post(ad.clone());
                ad.observed_at_unix_ms = now;
                ad.capabilities.publish_isolation = probe;
                post(ad.clone());
            }
            if role == MachineRole::PublishOnly {
                let first = fleet.connections.lock()[id]
                    .windows_probe_received_at
                    .unwrap();
                assert_eq!(first.observed_at_unix_ms, now);
                ad.observed_at_unix_ms += 2_000;
                post(ad);
                assert_eq!(
                    fleet.connections.lock()[id].windows_probe_received_at,
                    Some(first)
                );
            }
            fleet
                .windows_publish_hosts
                .lock()
                .unwrap()
                .insert(id.into(), "host".into());
        }
        let request = publication_leg(true);
        let send = || {
            let selected = selected_executor(&fleet.connections.lock()["publisher"]);
            fleet.send_new_admission(
                &selected,
                &request,
                false,
                ExecutorMessage::DrainModeRequest {
                    correlation_id: "publication-test".into(),
                    enabled: false,
                },
            )
        };
        let health = || {
            fleet
                .executor_health(crate::unix_time_ms())
                .into_iter()
                .find(|entry| entry.identity.executor_id == "publisher")
                .unwrap()
        };
        assert_eq!(
            health().effective_publish_isolation,
            Some(EffectivePublishIsolation::WindowsCrossCheckPass)
        );
        assert!(send().is_ok());
        {
            let mut entries = fleet.connections.lock();
            let entry = entries.get_mut("general").unwrap();
            let receipt = entry.windows_sample_received_at.as_mut().unwrap();
            receipt.received_at = Instant::now() - Duration::from_millis(WINDOWS_TOKEN_FRESH_MS);
            receipt.received_at_unix_ms = now - WINDOWS_TOKEN_FRESH_MS;
        }
        let Some(EffectivePublishIsolation::Refused(shown)) = health().effective_publish_isolation
        else {
            panic!("executor health still allows the publisher");
        };
        {
            let entries = fleet.connections.lock();
            let hosts = fleet.windows_publish_hosts.lock().unwrap();
            let rolled_back =
                effective_publish_isolation(&entries["publisher"], &entries, &hosts, now - 5_000);
            assert_eq!(
                rolled_back,
                EffectivePublishIsolation::Refused(shown.clone())
            );
        }
        let rejected = send().expect_err("expired claim still admitted");
        assert_eq!(
            rejected.reason,
            PlacementRejectionReason::NotPublishEligible { why: shown.clone() }
        );
        assert!(shown.contains("pid 17 claim by general"), "{shown}");
    }

    #[test]
    fn windows_evidence_receipt_follows_the_authenticated_link_lifetime() {
        use crate::enrollment::ExecutorHello;
        use cairn_common::executor_protocol::{
            WindowsExecutorInventory, WindowsIsolationSample, WindowsPrivilegeVerdict,
            WindowsProcessClaim, WindowsProcessInstance, WINDOWS_ISOLATION_POLICY_VERSION,
        };
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
        let now = crate::unix_time_ms();
        let (_, entry) = fleet_entry_at("win", "windows", 0, &[], now);
        let mut ad = (*entry.advertisement).clone();
        let instance = WindowsProcessInstance {
            pid: 17,
            creation_filetime: 5678,
        };
        ad.capabilities.windows_isolation = Some(WindowsIsolationSample {
            policy_version: WINDOWS_ISOLATION_POLICY_VERSION,
            measured_at_unix_ms: now - 8_000,
            inventory: WindowsExecutorInventory {
                boot_id: "7ce406fa-921d-4bb5-b0f3-aa7a30c675fc".into(),
                processes: vec![instance],
            },
            daemon: WindowsProcessClaim {
                instance,
                token: WindowsPrivilegeVerdict::CannotEscalate,
                measured_at_unix_ms: now - 8_000,
            },
            supervisor: None,
        });
        let receipt = || fleet.connections.lock()["win"].windows_sample_received_at;
        let attach = |advertisement| {
            let (sender, inbox) = mpsc::unbounded_channel();
            let generation = fleet
                .attach_advertised_executor_observed(
                    ExecutorHello::current(advertisement),
                    sender,
                    false,
                    |_| {},
                    |_| {},
                )
                .unwrap();
            (generation, inbox)
        };
        let (generation, _inbox) = attach(ad.clone());
        assert_eq!(receipt(), None);
        let publish = |generation, ad| {
            fleet
                .update_advertisement_with("win", generation, ad, |_| {})
                .is_some()
        };
        assert!(publish(generation, ad.clone()));
        let first = receipt().unwrap();
        assert_eq!(first.observed_at_unix_ms, now);
        let mut beat = ad.clone();
        beat.observed_at_unix_ms += 30_000;
        assert!(publish(generation, beat));
        assert_eq!(receipt(), Some(first));
        let mut no_sample = ad.clone();
        no_sample.capabilities.windows_isolation = None;
        assert!(publish(generation, no_sample));
        assert!(publish(generation, ad.clone()));
        assert_eq!(receipt(), None, "an old sample must not regain its receipt");
        let mut different_boot = ad.clone();
        different_boot
            .capabilities
            .windows_isolation
            .as_mut()
            .unwrap()
            .inventory
            .boot_id = "1ce406fa-921d-4bb5-b0f3-aa7a30c675fc".into();
        assert!(publish(generation, different_boot.clone()));
        assert_eq!(receipt(), None);
        assert!(fleet.disconnect_advertised_executor("win", generation));
        let (new_generation, _inbox) = attach(different_boot.clone());
        assert_ne!(generation, new_generation);
        assert_eq!(receipt(), None, "Hello is not sampled evidence");
        assert!(!publish(generation, ad));
        assert!(publish(new_generation, different_boot));
        assert!(receipt().is_some());
    }

    #[test]
    fn a_secret_bearing_leg_goes_only_to_a_freshly_measured_publisher() {
        let stale = PUBLISH_ISOLATION_STALE_AFTER_MS + 60_000;
        let cases: [(MachineRole, Option<PublishIsolationEvidence>, Option<&str>); 9] = [
            (MachineRole::General, None, Some("role general")),
            (MachineRole::BuildsOnly, None, Some("role buildsOnly")),
            (MachineRole::InferenceOnly, None, Some("role inferenceOnly")),
            (MachineRole::ServicesOnly, None, Some("role servicesOnly")),
            (
                MachineRole::PublishOnly,
                None,
                Some("isolation unmeasured: executor not started as a publisher"),
            ),
            (
                MachineRole::PublishOnly,
                Some(isolation(
                    PublishIsolationVerdict::Unmeasured {
                        reason: "probe pending".into(),
                    },
                    0,
                )),
                Some("isolation unmeasured: probe pending"),
            ),
            (
                MachineRole::PublishOnly,
                Some(isolation(
                    PublishIsolationVerdict::Fail {
                        reason: "home is open".into(),
                    },
                    0,
                )),
                Some("isolation FAIL: home is open"),
            ),
            (
                MachineRole::PublishOnly,
                Some(isolation(PublishIsolationVerdict::Pass, stale)),
                Some("stale"),
            ),
            (
                MachineRole::PublishOnly,
                Some(isolation(PublishIsolationVerdict::Pass, 4 * 60_000)),
                None,
            ),
        ];
        for (role, evidence, refused) in cases {
            let mut connections = busy_home_and_idle_remote(role);
            Arc::make_mut(&mut connections.get_mut("sp1").unwrap().advertisement)
                .capabilities
                .publish_isolation = evidence.clone();
            let mut pinned = publication_leg(true);
            pinned.pinned_executor_id = Some("sp1".into());
            for request in [publication_leg(true), pinned] {
                let reason =
                    candidate_rejection(&connections["sp1"], PlacementScope::of(&request), NOW);
                match refused {
                    None => assert_eq!(reason, None, "{role:?} {evidence:?}"),
                    Some(why) => {
                        let Some(PlacementRejectionReason::NotPublishEligible { why: got }) =
                            &reason
                        else {
                            panic!("{role:?} {evidence:?}: {reason:?}");
                        };
                        assert!(got.contains(why), "{got}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_publisher_takes_only_the_publication_kinds_it_was_enrolled_for() {
        let stale = PUBLISH_ISOLATION_STALE_AFTER_MS + 60_000;
        let leg = |kind: PublicationKind, pinned: bool| {
            let mut request = publication_leg(true);
            request.publication = Some(PublicationCustody {
                publisher_required: true,
                kind,
            });
            if pinned {
                request.pinned_executor_id = Some("sp1".into());
            }
            request
        };
        let publisher = |kinds: Vec<PublicationKind>, age_ms: u64| {
            let mut connections = busy_home_and_idle_remote(MachineRole::PublishOnly);
            let entry = connections.get_mut("sp1").unwrap();
            entry.publish_kinds = kinds;
            Arc::make_mut(&mut entry.advertisement)
                .capabilities
                .publish_isolation = Some(isolation(PublishIsolationVerdict::Pass, age_ms));
            connections
        };
        let rejection = |connections: &HashMap<String, ExecutorConnectionState>,
                         request: &CellRequest| {
            candidate_rejection(&connections["sp1"], PlacementScope::of(request), NOW)
        };
        let cases = [
            (
                vec![PublicationKind::DesktopRelease],
                PublicationKind::Executor,
                "publishes desktopRelease, not executor",
            ),
            (
                PublicationKind::PUBLISHER_DEFAULT.to_vec(),
                PublicationKind::DesktopRelease,
                "publishes executor, toolPin, not desktopRelease",
            ),
        ];
        for (kinds, kind, why) in cases {
            let connections = publisher(kinds.clone(), 4 * 60_000);
            for pinned in [false, true] {
                let reason = rejection(&connections, &leg(kind, pinned));
                assert!(
                    matches!(&reason, Some(PlacementRejectionReason::NotPublishEligible { why: got }) if got == why),
                    "{kinds:?} {kind:?} pinned={pinned}: {reason:?}"
                );
            }
        }

        let desktop = vec![PublicationKind::DesktopRelease];
        let fresh = publisher(desktop.clone(), 4 * 60_000);
        assert_eq!(
            rejection(&fresh, &leg(PublicationKind::DesktopRelease, false)),
            None
        );
        let stale = publisher(desktop, stale);
        assert!(matches!(
            rejection(&stale, &leg(PublicationKind::DesktopRelease, false)),
            Some(PlacementRejectionReason::NotPublishEligible { why }) if why.contains("stale")
        ));
    }

    #[test]
    fn a_drained_publisher_refuses_an_interactive_release_leg() {
        let mut connections = busy_home_and_idle_remote(MachineRole::PublishOnly);
        let entry = connections.get_mut("sp1").unwrap();
        entry.publish_kinds = vec![PublicationKind::DesktopRelease];
        Arc::make_mut(&mut entry.advertisement)
            .capabilities
            .publish_isolation = Some(isolation(PublishIsolationVerdict::Pass, 0));
        let mut leg = publication_leg(true);
        leg.priority = CellPriority::AgentInteractive;
        leg.publication = Some(PublicationCustody {
            publisher_required: true,
            kind: PublicationKind::DesktopRelease,
        });
        assert_eq!(
            candidate_rejection(&connections["sp1"], PlacementScope::of(&leg), NOW),
            None
        );
        connections.get_mut("sp1").unwrap().drained = true;
        assert_eq!(
            candidate_rejection(&connections["sp1"], PlacementScope::of(&leg), NOW),
            Some(PlacementRejectionReason::Drained)
        );
    }

    #[test]
    fn a_publisher_enrolled_under_another_role_is_refused_all_work() {
        let mut connections = busy_home_and_idle_remote(MachineRole::General);
        Arc::make_mut(&mut connections.get_mut("sp1").unwrap().advertisement)
            .capabilities
            .publish_isolation = Some(isolation(PublishIsolationVerdict::Pass, 0));
        let mut pinned = spillable_request();
        pinned.pinned_executor_id = Some("sp1".into());
        for request in [
            spillable_request(),
            publication_leg(false),
            publication_leg(true),
            pinned,
        ] {
            assert!(matches!(
                candidate_rejection(&connections["sp1"], PlacementScope::of(&request), NOW),
                Some(PlacementRejectionReason::NotPublishEligible { why })
                    if why.starts_with("started as a publisher but enrolled as general")
            ));
        }
    }

    #[test]
    fn a_pin_by_name_onto_an_excluding_role_is_refused_naming_role_and_class() {
        let mut connections = busy_home_and_idle_remote(MachineRole::InferenceOnly);
        let mut request = targeted_request("linux");
        request.placement_work_class = PlacementWorkClass::AgentSessions;
        request.executor = Some(ExecutorSelector {
            name: Some("sp1".into()),
            ..ExecutorSelector::default()
        });
        survey_candidates(&connections, &[], &request, NOW)
            .err()
            .expect("an excluded pin is refused");

        connections.get_mut("sp1").unwrap().drained = true;
        survey_candidates(&connections, &[], &request, NOW)
            .err()
            .expect("still refused");
    }
}
