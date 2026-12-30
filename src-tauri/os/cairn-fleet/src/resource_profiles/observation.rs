use super::duration::{learn_speed, StartingStall};
use super::identity::test_phase_key;
use super::process_demand::suite_kills_from_row;
use super::process_peak::{fold_process_peak, CompletedSource, PeakRows, PeakSource};
use super::ProfileContext;
use crate::process_evidence::{
    KillAdmission, MachineAdmission, ProcessSample, SoloOomEvidence, SuiteKill, SuiteKills,
};
use crate::profile_reads::Writing;
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CommandResourceIdentity, CommandStop, ExecutionWarmth,
    MeasurementQuality, MemoryKill, MemoryKillCause, MemoryKillEvent, TestPhaseMeasurement,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::collections::BTreeMap;
use std::sync::Arc;

// WHY: a thirty-second of the gap, so one light run is never read as the
// command getting cheaper.
pub(super) const PEAK_DECAY_DIVISOR: u64 = 32;

#[allow(clippy::too_many_arguments)]
pub async fn observe_suite(
    db: Arc<LocalDb>,
    suite_key: Option<&str>,
    class: CellCommandClass,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
    kind: CompletionKind,
    machine: MachineAdmission,
    source: CompletedSource,
) {
    observe_suite_with_budget(
        db, suite_key, class, context, metadata, kind, machine, source, None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn observe_suite_with_budget(
    db: Arc<LocalDb>,
    suite_key: Option<&str>,
    class: CellCommandClass,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
    kind: CompletionKind,
    machine: MachineAdmission,
    source: CompletedSource,
    memory_budget_bytes: Option<u64>,
) {
    let Some(suite_key) = suite_key else { return };
    if kind == CompletionKind::SelectedNothing {
        return;
    }
    let peak_source = PeakSource::of(metadata, class, kind, source);
    let mut peak = metadata
        .peak_process
        .as_ref()
        .map(|peak| (peak.bytes, peak.name.clone()));
    let mut kills = KillsSeen::Neither;
    let mut solo_oom = None;
    if let Some(CommandStop::OomKilled {
        rss_bytes,
        machine_total_bytes,
        process_name,
        bound_bytes,
        pid,
        victim_unidentified,
        ..
    }) = &metadata.stop
    {
        if let Some(victim) = rss_bytes {
            if peak.as_ref().is_none_or(|(held, _)| victim > held) {
                peak = Some((*victim, process_name.clone()));
            }
        }
        let admission = KillAdmission::of(metadata, machine);
        if class.compiles_rust() && admission.co_resident_commands == Some(0) {
            let capacity_bytes = [*bound_bytes, memory_budget_bytes]
                .into_iter()
                .flatten()
                .filter(|&bytes| bytes > 0)
                .min();
            if let (Some(jobs), Some(capacity_bytes)) = (observed_jobs(metadata), capacity_bytes) {
                solo_oom = Some(SoloOomEvidence {
                    count: 1,
                    jobs,
                    capacity_bytes,
                    memory_brake: admission.memory_brake,
                    machine_total_bytes: *machine_total_bytes,
                    bound_bytes: *bound_bytes,
                    memory_budget_bytes,
                    victim_bytes: *rss_bytes,
                    tree_bytes: metadata.peak_rss_bytes,
                    process: observed_process(metadata),
                    killed_at_unix_ms: metadata.finished_at_unix_ms,
                });
            }
        }
        kills = KillsSeen::Killed(SuiteKill {
            event: Some(MemoryKillEvent {
                pid: (!victim_unidentified).then_some(*pid),
                victim_resident_bytes: *rss_bytes,
                killed_at_unix_ms: metadata.finished_at_unix_ms,
                bound_bytes: *bound_bytes,
                cause: if bound_bytes.is_some() {
                    MemoryKillCause::ExecutorCgroup
                } else {
                    MemoryKillCause::Unknown
                },
            }),
            machine_total_bytes: *machine_total_bytes,
            admission,
        });
    } else if kind == CompletionKind::Succeeded
        && (!class.is_compile_class()
            || metadata
                .build_job_processes
                .is_some_and(|jobs| jobs.speaks_for_a_typical_job()))
    {
        kills = KillsSeen::CleanRun;
    }
    let _ = record_suite_evidence(
        db,
        suite_key,
        context,
        metadata.finished_at_unix_ms,
        peak,
        kills,
        None,
        metadata.test_phase,
        slot_sample(metadata),
        peak_source,
        solo_oom,
        (!matches!(kills, KillsSeen::Killed(_))
            && metadata
                .build_job_processes
                .is_some_and(|jobs| jobs.speaks_for_a_typical_job()))
        .then(|| observed_process(metadata))
        .flatten(),
    )
    .await;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotSample {
    pub jobs: u32,
    pub tree_bytes: u64,
    pub cold: bool,
}

fn observed_process(metadata: &CellExecutionMeta) -> Option<ProcessSample> {
    let peak = metadata
        .peak_process
        .as_ref()
        .filter(|peak| peak.bytes > 0)?;
    Some(ProcessSample {
        name: peak.name.as_ref().filter(|name| !name.is_empty())?.clone(),
        bytes: peak.bytes,
        observed_at_unix_ms: metadata.finished_at_unix_ms,
    })
}

fn observed_jobs(metadata: &CellExecutionMeta) -> Option<u32> {
    let jobs = metadata.allocation.as_ref()?.build_jobs?;
    (jobs.jobs > 0 && jobs.command_sets_jobs.is_none() && jobs.caller_stated.is_none())
        .then_some(jobs.jobs)
}

pub fn slot_sample(metadata: &CellExecutionMeta) -> Option<SlotSample> {
    Some(SlotSample {
        jobs: observed_jobs(metadata)?,
        tree_bytes: metadata.peak_rss_bytes?,
        cold: matches!(
            metadata.warmth,
            Some(ExecutionWarmth::Cold | ExecutionWarmth::RepositoryOnly)
        ),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KillsSeen {
    Killed(SuiteKill),
    CleanRun,
    Neither,
}

pub async fn forget_kills_on(db: &LocalDb, executor_id: &str) -> Result<u64, String> {
    let _written = Writing::of(db);
    let executor_id = executor_id.to_string();
    let cleared_at = chrono::Utc::now().timestamp_millis();
    db.write(move |conn| {
        let executor_id = executor_id.clone();
        Box::pin(async move {
            let suffix = format!(":{executor_id}");
            conn.execute(
                "INSERT INTO executor_repairs (executor_id, repaired_at, memory_kills_cleared_at_unix_ms)
                 VALUES (?1, 0, ?2)
                 ON CONFLICT(executor_id) DO UPDATE SET memory_kills_cleared_at_unix_ms =
                     MAX(executor_repairs.memory_kills_cleared_at_unix_ms, excluded.memory_kills_cleared_at_unix_ms)",
                params![executor_id, cleared_at],
            ).await?;
            let cleared = conn.execute(
                &format!(
                    "UPDATE suite_memory_evidence SET {FORGET_SUITE_KILLS}
                     WHERE substr(executor_class, -?2) = ?1
                       AND (oom_kill_count > 0 OR oom_crowded_kill_count > 0)"
                ),
                params![suffix.clone(), suffix.len() as i64],
            ).await?;
            conn.execute(
                "UPDATE command_resource_profiles SET oom_alone_machine_bytes = NULL
                 WHERE substr(executor_class, -?2) = ?1 AND oom_alone_machine_bytes IS NOT NULL",
                params![suffix.clone(), suffix.len() as i64],
            ).await?;
            Ok(cleared)
        })
    }).await.map_err(|error| format!("Failed to forget the machine's kills: {error}"))
}

const FORGET_SUITE_KILLS: &str = "oom_kill_count = 0, oom_machine_total_bytes = NULL,
     oom_kill_memory_brake = NULL, oom_crowded_kill_count = 0,
     oom_crowded_most_co_resident = NULL, oom_crowded_memory_brake = NULL,
     oom_crowded_killed_at_unix_ms = NULL, oom_event_json = NULL";

pub async fn observe_suite_kill(
    db: Arc<LocalDb>,
    suite_key: &str,
    context: &ProfileContext,
    kill: &cairn_common::executor_protocol::OomKillReport,
    machine_total_bytes: Option<u64>,
    memory_brake: bool,
) {
    let victim = kill
        .footprint_bytes
        .map(|bytes| (bytes, kill.process_name.clone()));
    if victim.is_none() && machine_total_bytes.is_none() {
        return;
    }
    let _ = record_suite_evidence(
        db,
        suite_key,
        context,
        kill.killed_at_unix_ms,
        victim,
        KillsSeen::Killed(SuiteKill {
            event: Some(MemoryKillEvent {
                pid: (!kill.victim_unidentified).then_some(kill.pid),
                victim_resident_bytes: kill.footprint_bytes,
                killed_at_unix_ms: kill.killed_at_unix_ms,
                bound_bytes: None,
                cause: MemoryKillCause::Unknown,
            }),
            machine_total_bytes,
            admission: KillAdmission {
                co_resident_commands: None,
                memory_brake,
            },
        }),
        Some(kill.pid),
        None,
        None,
        PeakSource {
            killed: true,
            ..PeakSource::default()
        },
        None,
        None,
    )
    .await;
}

pub const RESIDENT_KILL_LEARNING_HORIZON_MS: u64 = 24 * 60 * 60 * 1_000;

const RESIDENT_KILL_IDENTITY_KEPT_MS: u64 = 2 * RESIDENT_KILL_LEARNING_HORIZON_MS;

#[allow(clippy::too_many_arguments)]
async fn record_suite_evidence(
    db: Arc<LocalDb>,
    suite_key: &str,
    context: &ProfileContext,
    finished_at_unix_ms: u64,
    peak: Option<(u64, Option<String>)>,
    kills: KillsSeen,
    resident_kill: Option<u32>,
    test_phase: Option<TestPhaseMeasurement>,
    slot: Option<SlotSample>,
    peak_source: PeakSource,
    solo_oom: Option<SoloOomEvidence>,
    latest_process: Option<ProcessSample>,
) -> Result<(), String> {
    let _written = Writing::teaching(&db, crate::profile_reads::suite_scopes(suite_key));
    if peak.is_none() && kills == KillsSeen::Neither && test_phase.is_none() && slot.is_none() {
        return Ok(());
    }
    let suite_key = suite_key.to_string();
    let context = context.clone();
    db.write(move |conn| {
        let suite_key = suite_key.clone();
        let context = context.clone();
        let peak = peak.clone();
        let solo_oom = solo_oom.clone();
        let latest_process = latest_process.clone();
        Box::pin(async move {
            if let Some(pid) = resident_kill {
                let inserted = conn
                    .execute(
                        "INSERT INTO resident_kills_learned (executor_class, killed_at_unix_ms, pid)
                         VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING",
                        params![
                            context.executor_class.clone(),
                            finished_at_unix_ms as i64,
                            pid as i64
                        ],
                    )
                    .await?;
                if inserted == 0 {
                    return Ok(());
                }
                conn.execute(
                    "DELETE FROM resident_kills_learned WHERE executor_class=?1 AND killed_at_unix_ms < ?2",
                    params![
                        context.executor_class.clone(),
                        finished_at_unix_ms.saturating_sub(RESIDENT_KILL_IDENTITY_KEPT_MS) as i64
                    ],
                )
                .await?;
            }
            let key = params![
                suite_key.clone(),
                context.executor_class.clone(),
                context.os.clone(),
                context.arch.clone()
            ];
            let (held, policy_observed_at, mut slots, cleared_at, held_process) = {
                let mut rows = conn
                    .query(
                        "SELECT oom_kill_count, oom_machine_total_bytes, 0, 0,
                                oom_kill_memory_brake, oom_crowded_kill_count,
                                oom_crowded_most_co_resident, oom_crowded_memory_brake,
                                oom_crowded_killed_at_unix_ms, oom_event_json, oom_policy_observed_at_unix_ms,
                                slot_trees_json, solo_oom_cleared_at_unix_ms, latest_non_oom_process_json
                         FROM suite_memory_evidence
                         WHERE suite_key=?1 AND executor_class=?2 AND os=?3 AND arch=?4",
                        key,
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => {
                        let mut kills = suite_kills_from_row(&row, 0)?;
                        kills.event = row.get::<Option<String>>(9)?.and_then(|json| serde_json::from_str(&json).ok());
                        (
                            kills,
                            row.get::<i64>(10)?.max(0) as u64,
                            serde_json::from_str::<BTreeMap<u32, u64>>(&row.get::<String>(11)?)
                                .expect("suite slot trees written as JSON"),
                            row.get::<i64>(12)?,
                            row.get::<Option<String>>(13)?,
                        )
                    },
                    None => (SuiteKills::default(), 0, BTreeMap::new(), 0, None),
                }
            };
            let mut new_kill = true;
            if let KillsSeen::Killed(kill) = kills {
                if let Some(event) = kill.event {
                    let json = serde_json::to_string(&event).expect("kill event serializes");
                    let solo_json = solo_oom.map(|kill| serde_json::to_string(&kill).expect("solo kill serializes"));
                    new_kill = conn.execute("INSERT INTO memory_kill_events (scope_kind, scope_key, executor_class, os, arch, toolchain_fingerprint, killed_at_unix_ms, event_json, solo_oom_json) VALUES ('suite',?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT DO NOTHING",
                        params![suite_key.clone(), context.executor_class.clone(), context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), event.killed_at_unix_ms as i64, json, solo_json]).await? > 0;
                }
            }
            let policy_at = if kills == KillsSeen::Neither { policy_observed_at } else { policy_observed_at.max(finished_at_unix_ms) };
            let ledger = match kills {
                KillsSeen::Killed(kill) if new_kill && finished_at_unix_ms >= policy_observed_at => held.fold(&kill, finished_at_unix_ms),
                KillsSeen::CleanRun if finished_at_unix_ms > policy_observed_at => SuiteKills::default(),
                _ => held,
            };
            let cleared_at = if kills == KillsSeen::CleanRun {
                cleared_at.max(finished_at_unix_ms as i64)
            } else {
                cleared_at
            };
            if let Some(slot) = slot.filter(|slot| slot.tree_bytes > 0) {
                match slots.get_mut(&slot.jobs) {
                    Some(held) if slot.tree_bytes >= *held => *held = slot.tree_bytes,
                    Some(held) => *held -= (*held - slot.tree_bytes) / PEAK_DECAY_DIVISOR,
                    None if slot.cold => { slots.insert(slot.jobs, slot.tree_bytes); }
                    None => {}
                }
            }
            let slot_json = serde_json::to_string(&slots).expect("slot trees serialize");
            let held_sample = held_process.as_ref()
                .and_then(|json| serde_json::from_str::<(String, ProcessSample)>(json).ok());
            let latest_process = latest_process
                .filter(|sample| held_sample.as_ref().is_none_or(|(_, held)| {
                    sample.observed_at_unix_ms > held.observed_at_unix_ms
                }))
                .map(|sample| serde_json::to_string(&(&context.toolchain_fingerprint, sample))
                    .expect("process sample serializes"))
                .or(held_process);
            let event_json = ledger.event.map(|event| serde_json::to_string(&event).expect("kill event serializes"));
            let crowded = ledger.crowded.as_ref();
            let (peak_bytes, peak_name) = match &peak {
                Some((bytes, name)) => (Some(*bytes as i64), name.clone()),
                None => (None, None),
            };
            conn.execute(
                r#"INSERT INTO suite_memory_evidence (suite_key, executor_class, os, arch, upper_process_peak_bytes, process_peak_name, oom_kill_count, oom_machine_total_bytes, updated_at_unix_ms, oom_kill_memory_brake, oom_crowded_kill_count, oom_crowded_most_co_resident, oom_crowded_memory_brake, oom_crowded_killed_at_unix_ms, upper_test_phase_peak_bytes, upper_test_phase_bytes_per_test, oom_event_json, oom_policy_observed_at_unix_ms, slot_trees_json, solo_oom_cleared_at_unix_ms, latest_non_oom_process_json, process_peak_at_unix_ms)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, CASE WHEN ?5 IS NULL THEN NULL ELSE ?9 END)
                   ON CONFLICT(suite_key, executor_class, os, arch) DO UPDATE SET
                     process_peak_at_unix_ms=CASE WHEN ?5 IS NULL THEN suite_memory_evidence.process_peak_at_unix_ms ELSE MAX(COALESCE(suite_memory_evidence.process_peak_at_unix_ms, 0), ?9) END,
                     upper_process_peak_bytes=CASE WHEN ?5 IS NULL THEN suite_memory_evidence.upper_process_peak_bytes WHEN suite_memory_evidence.upper_process_peak_bytes IS NULL OR ?5 >= suite_memory_evidence.upper_process_peak_bytes THEN ?5 ELSE suite_memory_evidence.upper_process_peak_bytes END,
                     process_peak_name=CASE WHEN ?5 IS NOT NULL AND (suite_memory_evidence.upper_process_peak_bytes IS NULL OR ?5 >= suite_memory_evidence.upper_process_peak_bytes) THEN COALESCE(?6, suite_memory_evidence.process_peak_name) ELSE suite_memory_evidence.process_peak_name END,
                     oom_kill_count=?7,
                     oom_machine_total_bytes=?8,
                     updated_at_unix_ms=MAX(suite_memory_evidence.updated_at_unix_ms, ?9),
                     oom_kill_memory_brake=?10,
                     oom_crowded_kill_count=?11,
                     oom_crowded_most_co_resident=?12,
                     oom_crowded_memory_brake=?13,
                     oom_crowded_killed_at_unix_ms=?14,
                     upper_test_phase_peak_bytes=CASE WHEN ?15 IS NULL THEN suite_memory_evidence.upper_test_phase_peak_bytes WHEN suite_memory_evidence.upper_test_phase_peak_bytes IS NULL OR ?15 > suite_memory_evidence.upper_test_phase_peak_bytes THEN ?15 ELSE suite_memory_evidence.upper_test_phase_peak_bytes END,
                     upper_test_phase_bytes_per_test=CASE WHEN ?16 IS NULL THEN suite_memory_evidence.upper_test_phase_bytes_per_test WHEN suite_memory_evidence.upper_test_phase_bytes_per_test IS NULL OR ?16 > suite_memory_evidence.upper_test_phase_bytes_per_test THEN ?16 ELSE suite_memory_evidence.upper_test_phase_bytes_per_test END,
                     oom_event_json=?17,
                     oom_policy_observed_at_unix_ms=?18,
                     slot_trees_json=?19,
                     solo_oom_cleared_at_unix_ms=?20,
                     latest_non_oom_process_json=?21"#,
                // WHY: a Vec, because in a debug build an `execute` over an array of
                // more than twenty parameters costs a 32 KiB poll frame.
                params![
                    suite_key.clone(),
                    context.executor_class.clone(),
                    context.os.clone(),
                    context.arch.clone(),
                    peak_bytes,
                    peak_name,
                    ledger.alone as i64,
                    (ledger.alone > 0).then_some(ledger.machine_total_bytes as i64),
                    finished_at_unix_ms as i64,
                    ledger.memory_brake.map(i64::from),
                    crowded.map_or(0, |crowded| crowded.count as i64),
                    crowded.and_then(|crowded| crowded.most_co_resident.map(i64::from)),
                    crowded.map(|crowded| i64::from(crowded.memory_brake)),
                    crowded.map(|crowded| crowded.last_killed_at_unix_ms as i64),
                    test_phase.map(|phase| phase.peak_bytes as i64),
                    test_phase.map(|phase| phase.bytes_per_concurrent_test() as i64),
                    event_json,
                    policy_at as i64,
                    slot_json,
                    cleared_at,
                    latest_process
                ]
                .into_iter()
                .collect::<cairn_db::turso::Result<Vec<_>>>()?,
            )
            .await?;
            let reading = match peak {
                Some((bytes, name)) => Some(peak_source.reading(bytes, name)),
                None if peak_source.killed => Some(peak_source.reading(0, None)),
                None => None,
            };
            if let Some(reading) = reading {
                fold_process_peak(conn, PeakRows::Suite(&suite_key), &context, &reading).await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionKind {
    Succeeded,
    Failed,
    SelectedNothing,
}

impl CompletionKind {
    pub fn classify(succeeded: bool, output: &str) -> Self {
        if !succeeded {
            Self::Failed
        } else if crate::check_declaration::declared_empty_selection(output) {
            Self::SelectedNothing
        } else {
            Self::Succeeded
        }
    }
}

pub async fn observe_completed(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    class: CellCommandClass,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
    kind: CompletionKind,
    source: CompletedSource,
) {
    let Some(identity) = identity else { return };
    if kind == CompletionKind::SelectedNothing {
        return;
    }
    if class == CellCommandClass::CargoTest
        && identity.suite.is_none()
        && kind == CompletionKind::Succeeded
    {
        if let Some(phase) = metadata.test_phase {
            let _ = record_suite_evidence(
                db.clone(),
                &test_phase_key(identity),
                context,
                metadata.finished_at_unix_ms,
                None,
                KillsSeen::Neither,
                None,
                Some(phase),
                None,
                PeakSource::of(metadata, class, kind, source),
                None,
                None,
            )
            .await;
        }
    }
    let Some(quality) = metadata.measurement_quality.as_ref() else {
        return;
    };
    let duration = (kind == CompletionKind::Succeeded
        && quality.duration != MeasurementQuality::Unavailable)
        .then_some(metadata.duration_ms)
        .flatten();
    let memory = (quality.memory != MeasurementQuality::Unavailable)
        .then_some(metadata.peak_rss_bytes)
        .flatten();
    let disk = (quality.disk != MeasurementQuality::Unavailable)
        .then_some(metadata.disk_delta_bytes)
        .flatten();
    if duration.is_none() && memory.is_none() && disk.is_none() {
        return;
    }
    let sets_own_jobs = (class.is_compile_class() || class == CellCommandClass::Other)
        && metadata
            .allocation
            .as_ref()
            .and_then(|allocation| allocation.build_jobs)
            .is_some_and(|jobs| jobs.command_sets_jobs.is_some());
    if let (false, Some(duration), Some(warmth), Some(load)) = (
        sets_own_jobs,
        duration,
        metadata.warmth,
        metadata.load_context.as_ref(),
    ) {
        if let Some(duration) = StartingStall::of(load).destall(duration) {
            learn_speed(
                db.clone(),
                identity,
                context,
                warmth,
                metadata,
                load,
                duration,
            )
            .await;
        }
    }
    let _ = update_profile_with(
        db,
        identity,
        context,
        metadata.finished_at_unix_ms,
        memory,
        disk,
        duration,
        kind == CompletionKind::Succeeded,
        PEAK_DECAY_DIVISOR,
        metadata.peak_process.as_ref(),
        PeakSource::of(metadata, class, kind, source),
    )
    .await;
}

pub async fn observe_memory_kill(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
) {
    let Some(identity) = identity else { return };
    let Some(CommandStop::OomKilled {
        rss_bytes: victim_resident_bytes,
        bound_bytes,
        pid,
        victim_unidentified,
        ..
    }) = &metadata.stop
    else {
        return;
    };
    let _ = record_memory_kill(
        db,
        identity,
        context,
        MemoryKill {
            victim_resident_bytes: victim_resident_bytes.unwrap_or(0),
            killed_at_unix_ms: metadata.finished_at_unix_ms,
            alone_on_machine_bytes: None,
            event: Some(MemoryKillEvent {
                pid: (!victim_unidentified).then_some(*pid),
                victim_resident_bytes: *victim_resident_bytes,
                killed_at_unix_ms: metadata.finished_at_unix_ms,
                bound_bytes: *bound_bytes,
                cause: if bound_bytes.is_some() {
                    MemoryKillCause::ExecutorCgroup
                } else {
                    MemoryKillCause::Unknown
                },
            }),
        },
    )
    .await;
}

pub(super) async fn record_memory_kill(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    kill: MemoryKill,
) -> Result<(), String> {
    let _written = Writing::teaching(&db, vec![crate::profile_reads::identity_scope(identity)]);
    let identity = identity.clone();
    let context = context.clone();
    db.write(move |conn| {
        let identity = identity.clone();
        let context = context.clone();
        Box::pin(async move {
            if let Some(event) = kill.event {
                let json = serde_json::to_string(&event).expect("kill event serializes");
                conn.execute("INSERT INTO memory_kill_events (scope_kind, scope_key, executor_class, os, arch, toolchain_fingerprint, killed_at_unix_ms, event_json) VALUES ('command',?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING",
                    params![format!("{}:{}", identity.version, identity.key), context.executor_class.clone(), context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), event.killed_at_unix_ms as i64, json]).await?;
            }
            conn.execute(
                r#"INSERT INTO command_resource_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, sample_count, updated_at_unix_ms, confidence_millis, oom_victim_rss_bytes, oom_killed_at_unix_ms, oom_alone_machine_bytes, oom_event_json)
                   VALUES (?1,?2,?3,?4,?5,?6,0,?7,0,?8,?7,NULL,?9)
                   ON CONFLICT(identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint) DO UPDATE SET
                     updated_at_unix_ms=MAX(command_resource_profiles.updated_at_unix_ms, excluded.updated_at_unix_ms),
                     oom_victim_rss_bytes=MAX(COALESCE(command_resource_profiles.oom_victim_rss_bytes, 0), excluded.oom_victim_rss_bytes),
                     oom_killed_at_unix_ms=MAX(COALESCE(command_resource_profiles.oom_killed_at_unix_ms, 0), excluded.oom_killed_at_unix_ms),
                     oom_alone_machine_bytes=NULL,
                     oom_event_json=CASE WHEN excluded.oom_killed_at_unix_ms > COALESCE(command_resource_profiles.oom_killed_at_unix_ms, 0) THEN excluded.oom_event_json ELSE command_resource_profiles.oom_event_json END"#,
                params![
                    identity.version as i64,
                    identity.key.clone(),
                    context.executor_class.clone(),
                    context.os.clone(),
                    context.arch.clone(),
                    context.toolchain_fingerprint.clone(),
                    kill.killed_at_unix_ms as i64,
                    kill.victim_resident_bytes as i64,
                    kill.event.and_then(|event| serde_json::to_string(&event).ok())
                ],
            )
            .await?;
            fold_process_peak(
                conn,
                PeakRows::Identity(&identity),
                &context,
                &PeakSource {
                    killed: true,
                    ..PeakSource::default()
                }
                .reading(kill.victim_resident_bytes, None),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn update_profile_with(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    finished: u64,
    memory: Option<u64>,
    disk: Option<u64>,
    duration: Option<u64>,
    held: bool,
    peak_decay_divisor: u64,
    peak_process: Option<&cairn_common::executor_protocol::PeakProcess>,
    peak_source: PeakSource,
) -> Result<(), String> {
    let _written = Writing::teaching(&db, vec![crate::profile_reads::identity_scope(identity)]);
    let identity = identity.clone();
    let context = context.clone();
    let process_bytes = peak_process.map(|peak| peak.bytes as i64);
    let process_name = peak_process.and_then(|peak| peak.name.clone());
    db.write(|conn| {
        let identity = identity.clone();
        let context = context.clone();
        let process_name = process_name.clone();
        Box::pin(async move {
            conn.execute(
                r#"INSERT INTO command_resource_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, sample_count, updated_at_unix_ms, upper_peak_rss_bytes, upper_disk_delta_bytes, upper_duration_ms, confidence_millis, upper_process_peak_bytes, process_peak_name)
                   VALUES (?1,?2,?3,?4,?5,?6,1,?7,?8,?9,?10,200,?13,?14)
                   ON CONFLICT(identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint) DO UPDATE SET
                     sample_count=MIN(command_resource_profiles.sample_count + 1, 10000),
                     updated_at_unix_ms=MAX(command_resource_profiles.updated_at_unix_ms, excluded.updated_at_unix_ms),
                     upper_peak_rss_bytes=CASE WHEN excluded.upper_peak_rss_bytes IS NULL THEN command_resource_profiles.upper_peak_rss_bytes WHEN command_resource_profiles.upper_peak_rss_bytes IS NULL OR excluded.upper_peak_rss_bytes >= command_resource_profiles.upper_peak_rss_bytes THEN excluded.upper_peak_rss_bytes ELSE command_resource_profiles.upper_peak_rss_bytes - ((command_resource_profiles.upper_peak_rss_bytes - excluded.upper_peak_rss_bytes) / ?12) END,
                     upper_disk_delta_bytes=CASE WHEN excluded.upper_disk_delta_bytes IS NULL THEN command_resource_profiles.upper_disk_delta_bytes WHEN command_resource_profiles.upper_disk_delta_bytes IS NULL OR excluded.upper_disk_delta_bytes >= command_resource_profiles.upper_disk_delta_bytes THEN excluded.upper_disk_delta_bytes ELSE command_resource_profiles.upper_disk_delta_bytes - ((command_resource_profiles.upper_disk_delta_bytes - excluded.upper_disk_delta_bytes) / 32) END,
                     upper_duration_ms=CASE WHEN excluded.upper_duration_ms IS NULL THEN command_resource_profiles.upper_duration_ms WHEN command_resource_profiles.upper_duration_ms IS NULL OR excluded.upper_duration_ms >= command_resource_profiles.upper_duration_ms THEN excluded.upper_duration_ms ELSE command_resource_profiles.upper_duration_ms - ((command_resource_profiles.upper_duration_ms - excluded.upper_duration_ms) / 32) END,
                     confidence_millis=MIN(1000, (MIN(command_resource_profiles.sample_count + 1, 10000) * 1000) / 5),
                     oom_alone_machine_bytes=CASE WHEN ?11 = 1 THEN NULL ELSE command_resource_profiles.oom_alone_machine_bytes END,
                     upper_process_peak_bytes=CASE WHEN ?13 IS NULL THEN command_resource_profiles.upper_process_peak_bytes WHEN command_resource_profiles.upper_process_peak_bytes IS NULL OR ?13 >= command_resource_profiles.upper_process_peak_bytes THEN ?13 ELSE command_resource_profiles.upper_process_peak_bytes END,
                     process_peak_name=CASE WHEN ?13 IS NOT NULL AND (command_resource_profiles.upper_process_peak_bytes IS NULL OR ?13 >= command_resource_profiles.upper_process_peak_bytes) THEN COALESCE(?14, command_resource_profiles.process_peak_name) ELSE command_resource_profiles.process_peak_name END"#,
                params![identity.version as i64, identity.key.clone(), context.executor_class.clone(), context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), finished as i64, memory.map(|value| value as i64), disk.map(|value| value as i64), duration.map(|value| value as i64), held as i64, peak_decay_divisor.max(1) as i64, process_bytes, process_name.clone()],
            ).await?;
            if let Some(bytes) = process_bytes {
                fold_process_peak(
                    conn,
                    PeakRows::Identity(&identity),
                    &context,
                    &peak_source.reading(bytes as u64, process_name),
                )
                .await?;
            }
            Ok(())
        })
    }).await.map_err(|error| error.to_string())
}
