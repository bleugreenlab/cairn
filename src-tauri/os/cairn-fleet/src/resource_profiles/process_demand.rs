use super::identity::{
    is_class_suite, is_narrow_suite, suite_display, test_phase_key, NARROW_CLASS_SUFFIX,
};
use super::process_peak::MEMORY_EVIDENCE_STALE_AFTER_MS;
use super::ProfileContext;
use crate::process_evidence::{
    ProcessDemand, ProcessEvidence, ProcessSample, SoloOomEvidence, SuiteKills,
};
use crate::profile_reads::Lookup;
use cairn_common::executor_protocol::{
    CellCommandClass, CommandResourceIdentity, CrowdedKills, ProcessDemandBasis, TestPhaseEvidence,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::collections::BTreeMap;
use std::sync::Arc;

pub async fn resolve_process_demand(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    suite_key: Option<&str>,
    class: CellCommandClass,
    proved_compile: Option<&str>,
    context: &ProfileContext,
) -> ProcessEvidence {
    let mut unreadable_memory = Vec::new();
    let (own, own_elsewhere) = match identity {
        Some(identity) => memory_lookup(
            load_identity_process_peak(db.clone(), identity, context).await,
            "identity_process_peak",
            &mut unreadable_memory,
        ),
        None => (ProcessEvidence::default(), None),
    };
    let suite = match suite_key {
        Some(key) => memory_lookup(
            load_suite_evidence(db.clone(), key, context).await,
            "suite_evidence",
            &mut unreadable_memory,
        ),
        None => None,
    };
    let class_suite = suite_key.is_some_and(is_class_suite);
    let measured_nowhere = own.is_empty() && own_elsewhere.is_none();
    let suite_applies = !class_suite || measured_nowhere;
    let kills_here = suite.as_ref().and_then(|suite| suite.kills_here.clone());
    let suite_peak = suite
        .as_ref()
        .filter(|_| suite_applies)
        .and_then(|suite| suite.peak.clone())
        .map(|(bytes, name, measured_on)| ProcessDemand {
            peak_bytes: bytes,
            name,
            suite: suite_key.map(suite_display),
            measured_on: Some(measured_on),
            kills_here: None,
            basis: match class_suite {
                true => ProcessDemandBasis::ClassPrior {
                    platform: None,
                    compiles: None,
                },
                false => ProcessDemandBasis::ThisPlatform,
            },
        });
    let (suite_named, suite_unattributed) = match suite_peak {
        Some(peak) if peak.name.is_some() => (Some(peak), None),
        unattributed => (None, unattributed),
    };
    let unattributed = ProcessDemand::max(own.unattributed, suite_unattributed);
    let mut demand = ProcessDemand::max(own.demand, suite_named);
    if demand.is_none() {
        let suite_elsewhere = suite
            .as_ref()
            .filter(|_| suite_applies)
            .and_then(|suite| suite.elsewhere.clone())
            .map(|(bytes, name, measured_on, platform)| ProcessDemand {
                peak_bytes: bytes,
                name: Some(name),
                suite: suite_key.map(suite_display),
                measured_on: Some(measured_on),
                kills_here: None,
                basis: match class_suite {
                    true => ProcessDemandBasis::ClassPrior {
                        platform: Some(platform),
                        compiles: None,
                    },
                    false => ProcessDemandBasis::OtherPlatform { platform },
                },
            });
        demand = ProcessDemand::max(own_elsewhere, suite_elsewhere);
    }
    let project_id = suite_key
        .and_then(|key| key.split_once('/'))
        .map(|(project_id, _)| project_id);
    let narrow_class = class_suite && suite_key.is_some_and(is_narrow_suite);
    if narrow_class && measured_nowhere && class.compiles_rust() {
        if let Some(project_id) = project_id {
            let narrow = memory_lookup(
                load_class_prior(db.clone(), project_id, context, PriorScope::Narrow).await,
                "narrow_class_prior",
                &mut unreadable_memory,
            );
            demand = ProcessDemand::max(demand, narrow);
        }
    }
    if demand.is_none() && class.compiles_rust() {
        if let Some(project_id) = project_id {
            demand = memory_lookup(
                load_class_prior(db.clone(), project_id, context, PriorScope::Heavy).await,
                "class_prior",
                &mut unreadable_memory,
            );
        }
    }
    let unmeasured_compile = demand.is_none() && class.compiles_rust();
    match (&mut demand, kills_here) {
        (Some(demand), kills) => demand.kills_here = kills,
        (None, Some(kills)) => {
            demand = Some(ProcessDemand {
                peak_bytes: 0,
                name: None,
                suite: suite_key.map(suite_display),
                measured_on: Some(context.executor_class.clone()),
                kills_here: Some(kills),
                basis: ProcessDemandBasis::ThisPlatform,
            })
        }
        (None, None) => {}
    }
    if let Some(ProcessDemand {
        basis: ProcessDemandBasis::ClassPrior { compiles, .. },
        ..
    }) = &mut demand
    {
        *compiles = proved_compile.map(str::to_owned);
    }
    let own = suite.filter(|_| !class_suite);
    let identity_phase =
        match identity.filter(|_| class_suite && class == CellCommandClass::CargoTest) {
            Some(identity) => memory_lookup(
                load_suite_evidence(db, &test_phase_key(identity), context).await,
                "identity_test_phase",
                &mut unreadable_memory,
            )
            .and_then(|evidence| evidence.test_phase),
            None => None,
        };
    ProcessEvidence {
        unreadable_memory,
        demand,
        unattributed,
        unmeasured_compile,
        test_phase: own
            .as_ref()
            .and_then(|suite| suite.test_phase)
            .or(identity_phase),
        slot_trees: own
            .as_ref()
            .map_or_else(BTreeMap::new, |suite| suite.slot_trees.clone()),
        representative_suite_process: own
            .as_ref()
            .and_then(|suite| suite.representative_process.clone()),
        solo_ooms: own.map_or_else(Vec::new, |suite| suite.solo_ooms),
        slot_tree: None,
    }
}

pub(super) fn memory_lookup<T: Default>(
    result: Result<T, String>,
    query: &str,
    failures: &mut Vec<cairn_common::executor_protocol::MemoryEvidenceFailure>,
) -> T {
    match result {
        Ok(value) => value,
        Err(error) => {
            let lower = error.to_ascii_lowercase();
            let error_class = if lower.contains("no such column") || lower.contains("no such table")
            {
                "schema"
            } else {
                "store"
            };
            failures.push(cairn_common::executor_protocol::MemoryEvidenceFailure {
                query: query.into(),
                error_class: error_class.into(),
                error: error.chars().take(512).collect(),
            });
            T::default()
        }
    }
}

pub(super) const RUST_COMPILER_PROCESS: &str = "rustc";

fn platform_label(os: &str, arch: &str, context: &ProfileContext) -> String {
    if os == context.os {
        arch.to_string()
    } else {
        format!("{os} {arch}")
    }
}

#[derive(Clone)]
struct SuiteEvidence {
    peak: Option<(u64, Option<String>, String)>,
    kills_here: Option<SuiteKills>,
    elsewhere: Option<(u64, String, String, String)>,
    test_phase: Option<TestPhaseEvidence>,
    slot_trees: BTreeMap<u32, u64>,
    solo_ooms: Vec<SoloOomEvidence>,
    representative_process: Option<ProcessSample>,
}

async fn load_identity_process_peak(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
) -> Result<(ProcessEvidence, Option<ProcessDemand>), String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "identity_process_peak\u{1f}{}\u{1f}{}\u{1f}{}",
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
            let mut rows = conn
                .query(
                    "SELECT executor_class, upper_process_peak_bytes, process_peak_name, oom_victim_rss_bytes, os, arch
                     FROM command_resource_profiles
                     WHERE identity_version=?1 AND command_identity=?2",
                    params![identity.version as i64, identity.key],
                )
                .await?;
            let mut evidence = ProcessEvidence::default();
            let mut elsewhere: Option<ProcessDemand> = None;
            while let Some(row) = rows.next().await? {
                let measured_on = row.get::<String>(0)?;
                let measured = row.get::<Option<i64>>(1)?.map(|value| value as u64);
                let name = row.get::<Option<String>>(2)?;
                let victim = row.get::<Option<i64>>(3)?.map(|value| value as u64);
                let os = row.get::<String>(4)?;
                let arch = row.get::<String>(5)?;
                let basis = if os == context.os && arch == context.arch {
                    ProcessDemandBasis::ThisPlatform
                } else {
                    ProcessDemandBasis::OtherPlatform {
                        platform: platform_label(&os, &arch, &context),
                    }
                };
                let at = |peak_bytes, name| {
                    Some(ProcessDemand {
                        peak_bytes,
                        name,
                        suite: None,
                        measured_on: Some(measured_on.clone()),
                        kills_here: None,
                        basis: basis.clone(),
                    })
                };
                let (single, unattributed) = match name {
                    Some(_) => (measured.max(victim), None),
                    None => (victim, measured),
                };
                if !basis.is_this_platform() {
                    if let Some(peak) = single {
                        elsewhere = ProcessDemand::max(elsewhere, at(peak, name));
                    }
                    continue;
                }
                if let Some(peak) = single {
                    evidence.demand = ProcessDemand::max(evidence.demand, at(peak, name));
                }
                if let Some(peak) = unattributed {
                    evidence.unattributed =
                        ProcessDemand::max(evidence.unattributed, at(peak, None));
                }
            }
            Ok((evidence, elsewhere))
        })
    })
    .await
    .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

async fn load_suite_evidence(
    db: Arc<LocalDb>,
    suite_key: &str,
    context: &ProfileContext,
) -> Result<Option<SuiteEvidence>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "suite_evidence\u{1f}{suite_key}\u{1f}{}",
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let suite_key = suite_key.to_string();
    let context = context.clone();
    let read = db
        .read(|conn| {
            let suite_key = suite_key.clone();
            let context = context.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT executor_class, upper_process_peak_bytes, process_peak_name,
                            oom_kill_count, oom_machine_total_bytes, os, arch,
                            oom_kill_memory_brake, oom_crowded_kill_count,
                            oom_crowded_most_co_resident, oom_crowded_memory_brake,
                            oom_crowded_killed_at_unix_ms, upper_test_phase_peak_bytes,
                            upper_test_phase_bytes_per_test, slot_trees_json, solo_oom_cleared_at_unix_ms,
                            latest_non_oom_process_json
                     FROM suite_memory_evidence
                     WHERE suite_key=?1",
                        params![suite_key.clone()],
                    )
                    .await?;
                let mut evidence = SuiteEvidence {
                    peak: None,
                    kills_here: None,
                    elsewhere: None,
                    test_phase: None,
                    slot_trees: BTreeMap::new(),
                    solo_ooms: Vec::new(),
                    representative_process: None,
                };
                let mut any = false;
                let mut cleared_at = None;
                while let Some(row) = rows.next().await? {
                    any = true;
                    let executor_class = row.get::<String>(0)?;
                    let os = row.get::<String>(5)?;
                    let arch = row.get::<String>(6)?;
                    if os != context.os || arch != context.arch {
                        let peak = row.get::<Option<i64>>(1)?.map(|value| value as u64);
                        if let (Some(peak), Some(name)) = (peak, row.get::<Option<String>>(2)?) {
                            if evidence
                                .elsewhere
                                .as_ref()
                                .is_none_or(|(held, ..)| peak > *held)
                            {
                                evidence.elsewhere = Some((
                                    peak,
                                    name,
                                    executor_class,
                                    platform_label(&os, &arch, &context),
                                ));
                            }
                        }
                        continue;
                    }
                    if let Some(peak) = row.get::<Option<i64>>(1)?.map(|value| value as u64) {
                        if evidence
                            .peak
                            .as_ref()
                            .is_none_or(|(held, _, _)| peak > *held)
                        {
                            evidence.peak =
                                Some((peak, row.get::<Option<String>>(2)?, executor_class.clone()));
                        }
                    }
                    let sample = row.get::<Option<String>>(16)?
                        .and_then(|json| serde_json::from_str::<(String, ProcessSample)>(&json).ok())
                        .filter(|(toolchain, _)| toolchain == &context.toolchain_fingerprint)
                        .map(|(_, sample)| sample);
                    if let Some(sample) = sample {
                        if evidence.representative_process.as_ref().is_none_or(|held| {
                            (sample.observed_at_unix_ms, sample.bytes) > (held.observed_at_unix_ms, held.bytes)
                        }) {
                            evidence.representative_process = Some(sample);
                        }
                    }
                    if executor_class == context.executor_class {
                        let kills = suite_kills_from_row(&row, 3)?;
                        if kills.alone > 0 || kills.crowded.is_some() {
                            evidence.kills_here = Some(kills);
                        }
                        let peak = row.get::<Option<i64>>(12)?;
                        let per_test = row.get::<Option<i64>>(13)?;
                        if let (Some(peak), Some(per_test)) = (peak, per_test) {
                            evidence.test_phase = Some(TestPhaseEvidence {
                                peak_bytes: peak.max(0) as u64,
                                bytes_per_concurrent_test: per_test.max(0) as u64,
                            });
                        }
                        evidence.slot_trees = serde_json::from_str(&row.get::<String>(14)?)
                            .expect("suite slot trees written as JSON");
                        cleared_at = Some(row.get::<i64>(15)?);
                    }
                }
                if let Some(cleared_at) = cleared_at {
                        let executor_id = context.executor_class.rsplit_once(':')
                            .map_or(context.executor_class.as_str(), |(_, id)| id);
                        let mut repair = conn.query(
                            "SELECT memory_kills_cleared_at_unix_ms FROM executor_repairs
                             WHERE executor_id=?1",
                            params![executor_id],
                        ).await?;
                        let cleared_at = match repair.next().await? {
                            Some(row) => cleared_at.max(row.get::<i64>(0)?),
                            None => cleared_at,
                        };
                        let mut kills = conn.query(
                            "SELECT solo_oom_json FROM memory_kill_events
                             WHERE scope_kind='suite' AND scope_key=?1 AND executor_class=?2
                               AND os=?3 AND arch=?4 AND toolchain_fingerprint=?5
                               AND killed_at_unix_ms>?6 AND solo_oom_json IS NOT NULL
                             ORDER BY killed_at_unix_ms DESC",
                            params![suite_key.clone(), context.executor_class.clone(), context.os.clone(),
                                context.arch.clone(), context.toolchain_fingerprint.clone(), cleared_at],
                        ).await?;
                        let mut solo = BTreeMap::<_, SoloOomEvidence>::new();
                        while let Some(kill_row) = kills.next().await? {
                            let Ok(kill) = serde_json::from_str::<SoloOomEvidence>(&kill_row.get::<String>(0)?) else {
                                continue;
                            };
                            if evidence.representative_process.as_ref().is_some_and(|sample| kill.superseded_by(sample)) {
                                continue;
                            }
                            solo.entry((
                                kill.jobs,
                                kill.machine_total_bytes,
                                kill.bound_bytes,
                                kill.memory_budget_bytes,
                                kill.memory_brake,
                            ))
                                .and_modify(|held| held.count = held.count.saturating_add(1))
                                .or_insert(kill);
                        }
                        evidence.solo_ooms = solo.into_values().collect();
                }
                Ok(any.then_some(evidence))
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

pub(super) fn suite_kills_from_row(
    row: &cairn_db::turso::Row,
    first: usize,
) -> Result<SuiteKills, cairn_db::turso::Error> {
    let alone = row.get::<i64>(first)?.max(0) as u32;
    let total = row.get::<Option<i64>>(first + 1)?;
    let crowded_count = row.get::<i64>(first + 5)?.max(0) as u32;
    Ok(SuiteKills {
        event: None,
        alone: if total.is_some() { alone } else { 0 },
        machine_total_bytes: total.map_or(0, |total| total.max(0) as u64),
        memory_brake: row.get::<Option<i64>>(first + 4)?.map(|brake| brake != 0),
        crowded: (crowded_count > 0)
            .then(|| -> Result<_, cairn_db::turso::Error> {
                Ok(CrowdedKills {
                    count: crowded_count,
                    most_co_resident: row
                        .get::<Option<i64>>(first + 6)?
                        .map(|commands| commands.max(0) as u32),
                    memory_brake: row
                        .get::<Option<i64>>(first + 7)?
                        .is_some_and(|brake| brake != 0),
                    last_killed_at_unix_ms: row
                        .get::<Option<i64>>(first + 8)?
                        .map_or(0, |at| at.max(0) as u64),
                })
            })
            .transpose()?,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PriorScope {
    Heavy,
    Narrow,
}

async fn load_class_prior(
    db: Arc<LocalDb>,
    project_id: &str,
    context: &ProfileContext,
    scope: PriorScope,
) -> Result<Option<ProcessDemand>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "class_prior\u{1f}{scope:?}\u{1f}{project_id}\u{1f}{}",
            context.lookup_key()
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let prefix = format!("{project_id}/");
    let context = context.clone();
    let read = db
        .read(|conn| {
            let prefix = prefix.clone();
            let context = context.clone();
            Box::pin(async move {
                let mut rows = match scope {
                    PriorScope::Heavy => {
                        conn.query(
                            "WITH scope AS (
                               SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                   process_peak_name,
                                   COALESCE(process_peak_at_unix_ms, updated_at_unix_ms) AS sampled_at
                               FROM suite_memory_evidence
                               WHERE substr(suite_key, 1, ?2) = ?1 AND process_peak_name = ?3
                                 AND upper_process_peak_bytes IS NOT NULL)
                             SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                 process_peak_name
                             FROM scope
                             WHERE sampled_at >= (SELECT MAX(sampled_at) FROM scope) - ?4
                             ORDER BY upper_process_peak_bytes DESC
                             LIMIT 1",
                            params![
                                prefix.clone(),
                                prefix.len() as i64,
                                RUST_COMPILER_PROCESS,
                                MEMORY_EVIDENCE_STALE_AFTER_MS as i64
                            ],
                        )
                        .await?
                    }
                    PriorScope::Narrow => {
                        conn.query(
                            "WITH scope AS (
                               SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                   process_peak_name,
                                   COALESCE(process_peak_at_unix_ms, updated_at_unix_ms) AS sampled_at
                               FROM suite_memory_evidence
                               WHERE substr(suite_key, 1, ?2) = ?1
                                 AND substr(suite_key, length(suite_key) - ?4 + 1) = ?3
                                 AND process_peak_name IS NOT NULL
                                 AND upper_process_peak_bytes IS NOT NULL)
                             SELECT suite_key, executor_class, os, arch, upper_process_peak_bytes,
                                 process_peak_name
                             FROM scope
                             WHERE sampled_at >= (SELECT MAX(sampled_at) FROM scope) - ?5
                             ORDER BY upper_process_peak_bytes DESC
                             LIMIT 1",
                            params![
                                prefix.clone(),
                                prefix.len() as i64,
                                NARROW_CLASS_SUFFIX,
                                NARROW_CLASS_SUFFIX.len() as i64,
                                MEMORY_EVIDENCE_STALE_AFTER_MS as i64
                            ],
                        )
                        .await?
                    }
                };
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let suite_key = row.get::<String>(0)?;
                let os = row.get::<String>(2)?;
                let arch = row.get::<String>(3)?;
                Ok(Some(ProcessDemand {
                    peak_bytes: row.get::<i64>(4)?.max(0) as u64,
                    name: row.get::<Option<String>>(5)?,
                    suite: Some(suite_display(&suite_key)),
                    measured_on: Some(row.get::<String>(1)?),
                    kills_here: None,
                    basis: ProcessDemandBasis::ClassPrior {
                        platform: (os != context.os || arch != context.arch)
                            .then(|| platform_label(&os, &arch, &context)),
                        compiles: None,
                    },
                }))
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}
