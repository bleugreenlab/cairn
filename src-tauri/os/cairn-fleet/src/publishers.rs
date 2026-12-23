use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::{
    ExecutorIdentity, PeerFeature, PeerProtocol, WindowsExecutorInventory, WindowsIsolationSample,
    WindowsOwnerGap, WindowsPrivilegeVerdict, WindowsProcessClaim, WindowsProcessInstance,
    WINDOWS_ISOLATION_MAX_PROCESSES, WINDOWS_ISOLATION_POLICY_VERSION,
};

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
