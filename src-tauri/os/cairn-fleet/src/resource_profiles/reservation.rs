use super::charge::{charged_measurement, kill_floor, with_headroom, ResolvedResourceProfile};
use super::duration::{resolve_duration, upper_median};
use super::process_demand::memory_lookup;
use super::ProfileContext;
use crate::placement_facts::MemoryFit;
use crate::process_evidence::ProcessEvidence;
use crate::profile_reads::Lookup;
use cairn_common::executor_protocol::{
    memory_reservation_cap, CellCommandClass, CommandResourceIdentity, ExecutionWarmth,
    MemoryCeiling, MemoryKill, ReservationFallback, ReservationRationale, ResourceReservation,
    ResourceReservationSource, MEASURED_RESERVATION_HEADROOM_PERCENT,
    MIN_CONFIDENT_RESERVATION_SAMPLES,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::sync::Arc;

pub(super) const MIN_CONFIDENT_SAMPLES: u64 = MIN_CONFIDENT_RESERVATION_SAMPLES;
const HEADROOM_PERCENT: u32 = MEASURED_RESERVATION_HEADROOM_PERCENT;

const MEMORY_QUARANTINE_NUMERATOR: u64 = 9;
const MEMORY_QUARANTINE_DENOMINATOR: u64 = 10;

fn memory_peak_quarantined(peak_bytes: u64, memory_budget_bytes: Option<u64>) -> bool {
    memory_budget_bytes.is_some_and(|budget| {
        peak_bytes.saturating_mul(MEMORY_QUARANTINE_DENOMINATOR)
            >= budget.saturating_mul(MEMORY_QUARANTINE_NUMERATOR)
    })
}

pub fn cold_start_prior(
    class: CellCommandClass,
    pricing: &crate::reservation_plan::PricingFacts,
) -> ResourceReservation {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    let (memory, disk) = match class {
        CellCommandClass::CargoTest
        | CellCommandClass::CargoClippy
        | CellCommandClass::CargoCheck
        | CellCommandClass::ReleaseBuild => (2 * GIB, 4 * GIB),
        CellCommandClass::Build => (1536 * MIB, 2 * GIB),
        CellCommandClass::Typecheck => (1536 * MIB, 512 * MIB),
        CellCommandClass::Vitest => (GIB, GIB),
        CellCommandClass::Other => (512 * MIB, GIB),
    };
    let memory = pricing
        .memory_budget_bytes
        .map_or(memory, |budget| memory.min(memory_reservation_cap(budget)));
    let disk = pricing
        .disk_budget_bytes
        .map_or(disk, |budget| disk.min(budget));
    ResourceReservation {
        stated: None,
        memory_bytes: memory,
        disk_growth_bytes: disk,
        concurrency_units: 1,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FleetEvidence {
    pub(super) peaks: Vec<u64>,
    pub(super) disks: Vec<u64>,
}

pub(super) fn fleet_prior(
    evidence: &FleetEvidence,
    class_prior: &ResourceReservation,
    memory_budget_bytes: Option<u64>,
) -> Option<ResourceReservation> {
    let memory = fleet_memory_demand(evidence, memory_budget_bytes)?;
    let memory =
        memory_budget_bytes.map_or(memory, |budget| memory.min(memory_reservation_cap(budget)));
    let memory_bytes = memory.max(class_prior.memory_bytes);
    if memory_bytes <= class_prior.memory_bytes {
        return None;
    }
    let disk_growth_bytes = if evidence.disks.is_empty() {
        class_prior.disk_growth_bytes
    } else {
        with_headroom(upper_median(&evidence.disks)).max(class_prior.disk_growth_bytes)
    };
    Some(ResourceReservation {
        stated: None,
        memory_bytes,
        disk_growth_bytes,
        concurrency_units: class_prior.concurrency_units,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    })
}

fn fleet_memory_demand(evidence: &FleetEvidence, memory_budget_bytes: Option<u64>) -> Option<u64> {
    if evidence.peaks.is_empty() {
        return None;
    }
    let borrowed_peak = upper_median(&evidence.peaks);
    if memory_peak_quarantined(borrowed_peak, memory_budget_bytes) {
        return None;
    }
    Some(with_headroom(borrowed_peak))
}

pub fn declared_rationale(
    context: &ProfileContext,
    prior: ResourceReservation,
) -> ReservationRationale {
    ReservationRationale {
        stated_admission: None,
        declared_concurrency_units: Some(prior.concurrency_units),
        profile_key: None,
        profile_context: context.describe(),
        sample_count: 0,
        upper_peak_rss_bytes: None,
        upper_disk_growth_bytes: None,
        upper_duration_ms: None,
        prior,
        headroom_percent: HEADROOM_PERCENT,
        fallback: Some(ReservationFallback::CallerDeclared),
        memory_kill: None,
        slot_price: None,
        class_prior: None,
        unreadable_memory: Vec::new(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResourceProfile {
    pub(super) sample_count: u64,
    pub(super) upper_peak_rss_bytes: Option<u64>,
    pub(super) upper_disk_delta_bytes: Option<u64>,
    pub(super) upper_duration_ms: Option<u64>,
    pub(super) memory_kill: Option<MemoryKill>,
}

#[derive(Clone, Copy)]
pub struct DurationContext {
    pub class: CellCommandClass,
    pub warmth: ExecutionWarmth,
    pub now_unix_ms: u64,
}

pub(super) fn profile_rationale(
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    prior: &ResourceReservation,
    profile: Option<&ResourceProfile>,
    fallback: Option<ReservationFallback>,
) -> ReservationRationale {
    ReservationRationale {
        stated_admission: None,
        declared_concurrency_units: None,
        profile_key: identity.map(|identity| identity.key.clone()),
        profile_context: context.describe(),
        sample_count: profile.map_or(0, |profile| profile.sample_count),
        upper_peak_rss_bytes: profile.and_then(|profile| profile.upper_peak_rss_bytes),
        upper_disk_growth_bytes: profile.and_then(|profile| profile.upper_disk_delta_bytes),
        upper_duration_ms: profile.and_then(|profile| profile.upper_duration_ms),
        prior: prior.clone(),
        headroom_percent: HEADROOM_PERCENT,
        fallback,
        memory_kill: profile.and_then(|profile| profile.memory_kill),
        slot_price: None,
        class_prior: None,
        unreadable_memory: Vec::new(),
    }
}

pub async fn resolve_reservation(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    prior: ResourceReservation,
    memory_budget_bytes: Option<u64>,
    duration_context: DurationContext,
) -> ResolvedResourceProfile {
    let duration = resolve_duration(
        db.clone(),
        identity,
        context,
        duration_context.warmth,
        duration_context.class,
        duration_context.now_unix_ms,
    )
    .await;
    let Some(identity) = identity else {
        return ResolvedResourceProfile {
            reservation: prior.clone(),
            learned_estimate: None,
            rationale: profile_rationale(
                None,
                context,
                &prior,
                None,
                Some(ReservationFallback::NoCommandIdentity),
            ),
            duration,
            memory_fit: MemoryFit::Unknown,
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: None,
            process_evidence: ProcessEvidence::default(),
        };
    };
    let local = load_profile(db.clone(), identity, context).await;
    let cold_here = !matches!(
        &local,
        Ok(Some(profile)) if profile.sample_count >= MIN_CONFIDENT_SAMPLES
            && !profile
                .upper_peak_rss_bytes
                .is_some_and(|peak| memory_peak_quarantined(peak, memory_budget_bytes))
    );
    let mut unreadable_memory = Vec::new();
    let fleet_evidence = match cold_here {
        false => None,
        true => memory_lookup(
            load_fleet_evidence(db, identity, context).await.map(Some),
            "fleet_prior",
            &mut unreadable_memory,
        ),
    };
    let borrowed = fleet_evidence
        .as_ref()
        .and_then(|evidence| fleet_prior(evidence, &prior, memory_budget_bytes));
    let fit_for = |demand: Option<u64>| MemoryFit::of(demand, memory_budget_bytes);
    let prior = borrowed.clone().unwrap_or(prior);
    let rationale = |fallback: Option<ReservationFallback>, profile: Option<&ResourceProfile>| {
        let mut rationale = profile_rationale(Some(identity), context, &prior, profile, fallback);
        rationale.unreadable_memory = unreadable_memory.clone();
        rationale
    };
    let cold_fallback = |otherwise| match borrowed.is_some() {
        true => ReservationFallback::FleetPrior,
        false => otherwise,
    };
    let profile = match local {
        Ok(Some(profile)) => profile,
        Ok(None) => {
            return ResolvedResourceProfile {
                reservation: prior.clone(),
                learned_estimate: None,
                rationale: rationale(
                    Some(cold_fallback(ReservationFallback::NoProfileRecorded)),
                    None,
                ),
                duration,
                memory_fit: MemoryFit::Unknown,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
                process_evidence: ProcessEvidence::default(),
            };
        }
        Err(_) => {
            return ResolvedResourceProfile {
                reservation: prior.clone(),
                learned_estimate: None,
                rationale: rationale(Some(ReservationFallback::ProfileLookupFailed), None),
                duration,
                memory_fit: MemoryFit::Unknown,
                memory_fit_demand_bytes: None,
                memory_fit_floor_bytes: None,
                process_evidence: ProcessEvidence::default(),
            };
        }
    };
    let below_floor = profile.sample_count < MIN_CONFIDENT_SAMPLES;
    let memory_quarantined = profile
        .upper_peak_rss_bytes
        .is_some_and(|peak| memory_peak_quarantined(peak, memory_budget_bytes));
    let mut reservation = reservation_for_profile(
        &profile,
        prior.clone(),
        memory_budget_bytes,
        memory_quarantined,
    );
    reservation.measured_peak_bytes =
        measured_memory_demand(&profile, memory_quarantined, memory_budget_bytes);
    let resolved = ResolvedResourceProfile {
        reservation: reservation.clone(),
        learned_estimate: Some(cairn_common::executor_protocol::LearnedResourceEstimate {
            sample_count: profile.sample_count,
            upper_duration_ms: profile.upper_duration_ms,
            upper_peak_rss_bytes: profile.upper_peak_rss_bytes,
            upper_disk_growth_bytes: profile.upper_disk_delta_bytes,
        }),
        rationale: rationale(
            if memory_quarantined {
                Some(ReservationFallback::MemoryObservationQuarantined)
            } else if below_floor {
                Some(match reservation.source {
                    ResourceReservationSource::Learned => ReservationFallback::BelowConfidenceFloor,
                    _ => cold_fallback(ReservationFallback::BelowConfidenceFloor),
                })
            } else {
                None
            },
            Some(&profile),
        ),
        duration,
        memory_fit_demand_bytes: measured_memory_demand(
            &profile,
            memory_quarantined,
            memory_budget_bytes,
        ),
        memory_fit_floor_bytes: None,
        memory_fit: fit_for(measured_memory_demand(
            &profile,
            memory_quarantined,
            memory_budget_bytes,
        )),
        process_evidence: ProcessEvidence::default(),
    };
    floored_by_kill(resolved, profile.memory_kill, memory_budget_bytes)
}

fn floored_by_kill(
    mut resolved: ResolvedResourceProfile,
    kill: Option<MemoryKill>,
    memory_budget_bytes: Option<u64>,
) -> ResolvedResourceProfile {
    let Some(kill) = kill else {
        return resolved;
    };
    let floor = kill_floor(&kill);
    resolved.memory_fit_floor_bytes = Some(floor);
    if floor > resolved.reservation.memory_bytes {
        resolved.reservation.memory_bytes = floor;
        resolved.reservation.source = ResourceReservationSource::Unmeasured;
    }
    if let MemoryFit::Exceeds(ceiling) = MemoryFit::of(Some(floor), memory_budget_bytes) {
        let measured_past_it = matches!(
            resolved.memory_fit,
            MemoryFit::Exceeds(held) if held.estimate_bytes > floor
        );
        if !measured_past_it {
            resolved.memory_fit = MemoryFit::Exceeds(MemoryCeiling {
                killed_here: Some(kill),
                ..ceiling
            });
        }
    }
    resolved
}

fn measured_memory_demand(
    profile: &ResourceProfile,
    memory_quarantined: bool,
    memory_budget_bytes: Option<u64>,
) -> Option<u64> {
    if memory_quarantined {
        return None;
    }
    let peak = profile.upper_peak_rss_bytes?;
    Some(match profile.sample_count < MIN_CONFIDENT_SAMPLES {
        true => peak,
        false => charged_measurement(peak, memory_budget_bytes),
    })
}

pub(super) fn reservation_for_profile(
    profile: &ResourceProfile,
    prior: ResourceReservation,
    memory_budget_bytes: Option<u64>,
    memory_quarantined: bool,
) -> ResourceReservation {
    let measured_memory = measured_memory_demand(profile, memory_quarantined, memory_budget_bytes);
    let learned_disk = profile.upper_disk_delta_bytes.map(with_headroom);
    let (memory_bytes, disk_growth_bytes) = if profile.sample_count < MIN_CONFIDENT_SAMPLES {
        (
            measured_memory.map_or(prior.memory_bytes, |value| prior.memory_bytes.max(value)),
            profile
                .upper_disk_delta_bytes
                .map_or(prior.disk_growth_bytes, |value| {
                    prior.disk_growth_bytes.max(value)
                }),
        )
    } else {
        (
            measured_memory.unwrap_or(prior.memory_bytes),
            learned_disk.unwrap_or(prior.disk_growth_bytes),
        )
    };
    ResourceReservation {
        stated: None,
        memory_bytes,
        disk_growth_bytes,
        concurrency_units: prior.concurrency_units,
        // WHY: the executor holds resident Unmeasured claims against its
        // available-memory floor, so a prior labelled Learned disables that brake.
        source: match memory_bytes > prior.memory_bytes {
            true => ResourceReservationSource::Learned,
            false => prior.source,
        },
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

pub(super) async fn load_profile(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
) -> Result<Option<ResourceProfile>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "profile\u{1f}{}\u{1f}{}\u{1f}{}",
            identity.version,
            identity.key,
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let identity = identity.clone();
    let context = context.clone();
    let read = db.read(|conn| {
        let identity = identity.clone();
        let context = context.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT sample_count, upper_peak_rss_bytes, upper_disk_delta_bytes, upper_duration_ms,
                        oom_victim_rss_bytes, oom_killed_at_unix_ms, oom_alone_machine_bytes, oom_event_json
                 FROM command_resource_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND executor_class=?3
                   AND os=?4 AND arch=?5 AND toolchain_fingerprint=?6",
                params![identity.version as i64, identity.key, context.executor_class,
                    context.os, context.arch, context.toolchain_fingerprint],
            ).await?;
            match rows.next().await? {
                Some(row) => Ok(Some(ResourceProfile {
                    sample_count: row.get::<i64>(0)? as u64,
                    upper_peak_rss_bytes: row.get::<Option<i64>>(1)?.map(|value| value as u64),
                    upper_disk_delta_bytes: row.get::<Option<i64>>(2)?.map(|value| value as u64),
                    upper_duration_ms: row.get::<Option<i64>>(3)?.map(|value| value as u64),
                    memory_kill: match (row.get::<Option<i64>>(4)?, row.get::<Option<i64>>(5)?) {
                        (Some(victim), Some(killed_at)) => Some(MemoryKill {
                            victim_resident_bytes: victim as u64,
                            killed_at_unix_ms: killed_at as u64,
                            alone_on_machine_bytes: None,
                            event: row.get::<Option<String>>(7)?.and_then(|json| serde_json::from_str(&json).ok()),
                        }),
                        _ => None,
                    },
                })),
                None => Ok(None),
            }
        })
    }).await.map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

async fn load_fleet_evidence(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
) -> Result<FleetEvidence, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "fleet_evidence\u{1f}{}\u{1f}{}\u{1f}{}",
            identity.version,
            identity.key,
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let identity = identity.clone();
    let context = context.clone();
    let read = db
        .read(|conn| {
            let identity = identity.clone();
            let context = context.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT upper_peak_rss_bytes, upper_disk_delta_bytes
                 FROM command_resource_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND sample_count>=?3
                   AND NOT (executor_class=?4 AND os=?5 AND arch=?6 AND toolchain_fingerprint=?7)",
                        params![
                            identity.version as i64,
                            identity.key,
                            MIN_CONFIDENT_SAMPLES as i64,
                            context.executor_class,
                            context.os,
                            context.arch,
                            context.toolchain_fingerprint
                        ],
                    )
                    .await?;
                let mut evidence = FleetEvidence::default();
                while let Some(row) = rows.next().await? {
                    if let Some(peak) = row.get::<Option<i64>>(0)? {
                        evidence.peaks.push(peak as u64);
                    }
                    if let Some(disk) = row.get::<Option<i64>>(1)? {
                        evidence.disks.push(disk as u64);
                    }
                }
                Ok(evidence)
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}
