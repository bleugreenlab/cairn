use super::ProfileContext;
use crate::profile_reads::{Lookup, Writing};
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CommandResourceIdentity, ContentionEstimate,
    ContentionEvidence, ContentionFallback, DurationEstimate, DurationEvidence, DurationFallback,
    ExecutionLoadContext, ExecutionWarmth, DURATION_PROFILE_STALE_AFTER_MS, DURATION_SAMPLE_WINDOW,
    MIN_CONFIDENT_DURATION_SAMPLES,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::sync::Arc;

pub(super) const MIN_CONTENTION_SAMPLES: usize = 3;

pub(super) async fn load_contention_profile(
    db: Arc<LocalDb>,
    executor_class: &str,
    load: &ExecutionLoadContext,
) -> Result<Option<ContentionProfile>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "contention\u{1f}{executor_class}\u{1f}{}\u{1f}{}",
            load.co_resident_compile_jobs, load.co_resident_light_jobs
        ),
    );
    if let Some(hit) = lookup.hit() {
        return Ok(hit);
    }
    let executor_class = executor_class.to_string();
    let load = load.clone();
    let read = db.read(|conn| Box::pin(async move {
        let mut rows = conn.query(
            "SELECT sample_count, updated_at_unix_ms, recent_multiplier_millis FROM command_contention_profiles WHERE executor_class=?1 AND compile_jobs=?2 AND light_jobs=?3",
            params![executor_class, load.co_resident_compile_jobs as i64, load.co_resident_light_jobs as i64],
        ).await?;
        match rows.next().await? {
            Some(row) => Ok(Some(ContentionProfile {
                sample_count: row.get::<i64>(0)? as u64,
                updated_at_unix_ms: row.get::<i64>(1)? as u64,
                recent_multiplier_millis: decode_window(&row.get::<String>(2)?),
            })),
            None => Ok(None),
        }
    })).await.map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

pub(super) async fn record_contention(
    db: Arc<LocalDb>,
    context: &ProfileContext,
    load: &ExecutionLoadContext,
    finished: u64,
    multiplier_millis: u64,
) -> Result<(), String> {
    let _written = Writing::apart_from_needs(&db);
    // WHY: borrowed, not by value: an array's by-value iterator held across
    // these awaits overflows the trait-recursion limit proving the transport's
    // invoke future Send (E0275).
    for key in [context.executor_class.as_str(), "*"].iter() {
        let key = key.to_string();
        let load = load.clone();
        db.write(move |conn| {
            let key = key.clone();
            let load = load.clone();
            Box::pin(async move {
            let mut rows = conn.query(
                "SELECT sample_count, recent_multiplier_millis FROM command_contention_profiles WHERE executor_class=?1 AND compile_jobs=?2 AND light_jobs=?3",
                params![key.clone(), load.co_resident_compile_jobs as i64, load.co_resident_light_jobs as i64],
            ).await?;
            let (count, mut window) = match rows.next().await? {
                Some(row) => (row.get::<i64>(0)? as u64, decode_window(&row.get::<String>(1)?)),
                None => (0, Vec::new()),
            };
            window.push(multiplier_millis);
            while window.len() > DURATION_SAMPLE_WINDOW { window.remove(0); }
            let encoded = serde_json::to_string(&window).unwrap_or_else(|_| "[]".into());
            conn.execute(
                "INSERT INTO command_contention_profiles (executor_class, compile_jobs, light_jobs, sample_count, updated_at_unix_ms, recent_multiplier_millis) VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(executor_class, compile_jobs, light_jobs) DO UPDATE SET sample_count=excluded.sample_count, updated_at_unix_ms=excluded.updated_at_unix_ms, recent_multiplier_millis=excluded.recent_multiplier_millis",
                params![key, load.co_resident_compile_jobs as i64, load.co_resident_light_jobs as i64,
                    count.saturating_add(1).min(10_000) as i64, finished as i64, encoded],
            ).await?;
            Ok(())
            })
        }).await.map_err(|error| error.to_string())?;
    }

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ContentionProfile {
    pub(super) sample_count: u64,
    pub(super) updated_at_unix_ms: u64,
    pub(super) recent_multiplier_millis: Vec<u64>,
}

// WHY: `1/(1-f)` is unbounded as the stall nears total, and a ranking needs a
// finite price; at nine-tenths a machine is already priced at ten times its run.
pub const HOST_STALL_PRICED_CEILING_MILLIS: u32 = 900;

pub fn stall_penalty_ms(run_ms: u64, full_millis: u32) -> u64 {
    let full_millis = full_millis.min(HOST_STALL_PRICED_CEILING_MILLIS);
    u64::try_from(u128::from(run_ms) * u128::from(full_millis) / u128::from(1_000 - full_millis))
        .unwrap_or(u64::MAX)
}

fn destalled_ms(observed_ms: u64, full_millis: u32) -> u64 {
    let full_millis = full_millis.min(HOST_STALL_PRICED_CEILING_MILLIS);
    observed_ms.saturating_mul(u64::from(1_000 - full_millis)) / 1_000
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartingStall {
    Unmeasured,
    Stale,
    Measured(u32),
}

impl StartingStall {
    pub(super) fn of(load: &ExecutionLoadContext) -> Self {
        if load.host_stall_stale {
            return Self::Stale;
        }
        match (
            load.io_pressure_full_millis,
            load.memory_pressure_full_millis,
        ) {
            (None, None) => Self::Unmeasured,
            (io, memory) => Self::Measured(io.unwrap_or(0).max(memory.unwrap_or(0))),
        }
    }

    pub(super) fn destall(self, observed_ms: u64) -> Option<u64> {
        match self {
            Self::Unmeasured => Some(observed_ms),
            Self::Stale => None,
            Self::Measured(full_millis) => Some(destalled_ms(observed_ms, full_millis)),
        }
    }
}

pub fn teaches_baseline(load: &ExecutionLoadContext) -> bool {
    load.co_resident_compile_jobs == 0
        && load.co_resident_light_jobs == 0
        && StartingStall::of(load) != StartingStall::Stale
}

pub fn contention_prior(load: &ExecutionLoadContext) -> ContentionEstimate {
    ContentionEstimate {
        co_resident_compile_jobs: load.co_resident_compile_jobs,
        co_resident_light_jobs: load.co_resident_light_jobs,
        multiplier_millis: 1_000_u32
            .saturating_add(load.co_resident_compile_jobs.saturating_mul(600))
            .saturating_add(load.co_resident_light_jobs.saturating_mul(100)),
        source: ContentionEvidence::Prior,
        sample_count: 0,
        fallback: Some(ContentionFallback::NoGlobalCurve),
    }
}

pub async fn resolve_contention(
    db: Arc<LocalDb>,
    context: &ProfileContext,
    load: &ExecutionLoadContext,
    now_unix_ms: u64,
) -> ContentionEstimate {
    let mut lookup_failed = false;
    for (key, source, fallback) in [
        (
            context.executor_class.as_str(),
            ContentionEvidence::Machine,
            None,
        ),
        (
            "*",
            ContentionEvidence::Global,
            Some(ContentionFallback::NoMachineCurve),
        ),
    ] {
        match load_contention_profile(db.clone(), key, load).await {
            Ok(Some(profile))
                if profile.recent_multiplier_millis.len() >= MIN_CONTENTION_SAMPLES
                    && now_unix_ms.saturating_sub(profile.updated_at_unix_ms)
                        <= DURATION_PROFILE_STALE_AFTER_MS =>
            {
                return ContentionEstimate {
                    co_resident_compile_jobs: load.co_resident_compile_jobs,
                    co_resident_light_jobs: load.co_resident_light_jobs,
                    multiplier_millis: upper_median(&profile.recent_multiplier_millis)
                        .clamp(1_000, u32::MAX as u64)
                        as u32,
                    source,
                    sample_count: profile.sample_count,
                    fallback,
                };
            }
            Ok(_) => {}
            Err(_) => lookup_failed = true,
        }
    }
    let mut prior = contention_prior(load);
    if lookup_failed {
        prior.fallback = Some(ContentionFallback::ProfileLookupFailed);
    }
    prior
}

pub fn duration_prior(class: CellCommandClass) -> u64 {
    const SECOND: u64 = 1_000;
    match class {
        CellCommandClass::CargoTest
        | CellCommandClass::CargoClippy
        | CellCommandClass::CargoCheck
        | CellCommandClass::ReleaseBuild => 300 * SECOND,
        CellCommandClass::Build => 60 * SECOND,
        CellCommandClass::Typecheck | CellCommandClass::Vitest => 30 * SECOND,
        CellCommandClass::Other => 10 * SECOND,
    }
}

pub fn unmeasured_duration(
    class: CellCommandClass,
    context: &ProfileContext,
    identity: Option<&CommandResourceIdentity>,
    warmth: ExecutionWarmth,
    fallback: DurationFallback,
) -> DurationEstimate {
    DurationEstimate {
        predicted_ms: duration_prior(class),
        source: DurationEvidence::Unmeasured,
        sample_count: 0,
        profile_key: identity.map(|identity| identity.key.clone()),
        profile_context: context.describe(),
        warmth,
        updated_at_unix_ms: None,
        fallback: Some(fallback),
    }
}

pub async fn resolve_duration(
    db: Arc<LocalDb>,
    identity: Option<&CommandResourceIdentity>,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
    class: CellCommandClass,
    now_unix_ms: u64,
) -> DurationEstimate {
    let Some(identity) = identity else {
        return unmeasured_duration(
            class,
            context,
            None,
            warmth,
            DurationFallback::NoCommandIdentity,
        );
    };
    let prior = |fallback| unmeasured_duration(class, context, Some(identity), warmth, fallback);
    let profile = match load_duration_profile(db, identity, context, warmth).await {
        Ok(Some(profile)) => profile,
        Ok(None) => return prior(DurationFallback::NoProfileRecorded),
        Err(_) => return prior(DurationFallback::ProfileLookupFailed),
    };
    if profile.recent_ms.len() < MIN_CONFIDENT_DURATION_SAMPLES as usize {
        return prior(DurationFallback::BelowConfidenceFloor);
    }
    if now_unix_ms.saturating_sub(profile.updated_at_unix_ms) > DURATION_PROFILE_STALE_AFTER_MS {
        return prior(DurationFallback::ProfileTooOld);
    }
    DurationEstimate {
        predicted_ms: upper_median(&profile.recent_ms),
        source: DurationEvidence::Learned,
        sample_count: profile.sample_count,
        profile_key: Some(identity.key.clone()),
        profile_context: context.describe(),
        warmth,
        updated_at_unix_ms: Some(profile.updated_at_unix_ms),
        fallback: None,
    }
}

pub async fn learned_expectation(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    metadata: &CellExecutionMeta,
) -> Option<u64> {
    let warmth = metadata.warmth?;
    let started = metadata.started_at_unix_ms;
    let alone = resolve_duration(
        db.clone(),
        Some(identity),
        context,
        warmth,
        CellCommandClass::Other,
        started,
    )
    .await;
    if !alone.is_learned() || alone.predicted_ms == 0 {
        return None;
    }
    let load = metadata.load_context.clone().unwrap_or_default();
    let contention = resolve_contention(db, context, &load, started).await;
    let crowded = u64::try_from(
        u128::from(alone.predicted_ms) * u128::from(contention.multiplier_millis) / 1_000,
    )
    .unwrap_or(u64::MAX);
    let stall = match StartingStall::of(&load) {
        StartingStall::Measured(full_millis) => stall_penalty_ms(crowded, full_millis),
        StartingStall::Unmeasured | StartingStall::Stale => 0,
    };
    Some(crowded.saturating_add(stall))
}

pub(super) fn upper_median(samples: &[u64]) -> u64 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[sorted.len() / 2]
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DurationProfile {
    pub(super) sample_count: u64,
    pub(super) updated_at_unix_ms: u64,
    pub(super) recent_ms: Vec<u64>,
}

pub(super) async fn learn_speed(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
    metadata: &CellExecutionMeta,
    load: &ExecutionLoadContext,
    duration: u64,
) {
    let finished = metadata.finished_at_unix_ms;
    if teaches_baseline(load) {
        let _ = record_duration(db.clone(), identity, context, warmth, finished, duration).await;
        let _ = record_contention(db, context, load, finished, 1_000).await;
        return;
    }
    let baseline = resolve_duration(
        db.clone(),
        Some(identity),
        context,
        warmth,
        CellCommandClass::Other,
        finished,
    )
    .await;
    if baseline.is_learned() && baseline.predicted_ms > 0 {
        let multiplier = duration.saturating_mul(1_000) / baseline.predicted_ms;
        let _ = record_contention(db, context, load, finished, multiplier.max(1_000)).await;
    }
}

pub(super) async fn load_duration_profile(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
) -> Result<Option<DurationProfile>, String> {
    let lookup = Lookup::new(
        &db,
        format!(
            "duration_profile\u{1f}{}\u{1f}{}\u{1f}{}\u{1f}{}",
            identity.version,
            identity.key,
            context.lookup_key(),
            warmth.as_str()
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
                        "SELECT sample_count, updated_at_unix_ms, recent_duration_ms
                 FROM command_duration_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND executor_class=?3
                   AND os=?4 AND arch=?5 AND toolchain_fingerprint=?6 AND warmth=?7",
                        params![
                            identity.version as i64,
                            identity.key,
                            context.executor_class,
                            context.os,
                            context.arch,
                            context.toolchain_fingerprint,
                            warmth.as_str()
                        ],
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some(DurationProfile {
                        sample_count: row.get::<i64>(0)? as u64,
                        updated_at_unix_ms: row.get::<i64>(1)? as u64,
                        recent_ms: decode_window(&row.get::<String>(2)?),
                    })),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string());
    lookup.keep(&read);
    read
}

pub(super) fn decode_window(encoded: &str) -> Vec<u64> {
    serde_json::from_str::<Vec<u64>>(encoded).unwrap_or_default()
}

// WHY: LocalDb::write re-runs the closure on a write conflict, so the window's
// read-modify-write always describes one snapshot.
async fn record_duration(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    warmth: ExecutionWarmth,
    finished: u64,
    duration_ms: u64,
) -> Result<(), String> {
    let _written = Writing::apart_from_needs(&db);
    let identity = identity.clone();
    let context = context.clone();
    db.write(move |conn| {
        let identity = identity.clone();
        let context = context.clone();
        Box::pin(async move {
            let key = params![identity.version as i64, identity.key.clone(), context.executor_class.clone(),
                context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), warmth.as_str()];
            let mut rows = conn.query(
                "SELECT sample_count, updated_at_unix_ms, recent_duration_ms
                 FROM command_duration_profiles
                 WHERE identity_version=?1 AND command_identity=?2 AND executor_class=?3
                   AND os=?4 AND arch=?5 AND toolchain_fingerprint=?6 AND warmth=?7",
                key,
            ).await?;
            let existing = rows.next().await?;
            let (sample_count, newest, mut window) = match existing {
                Some(row) => (
                    row.get::<i64>(0)? as u64,
                    row.get::<i64>(1)? as u64,
                    decode_window(&row.get::<String>(2)?),
                ),
                None => (0, 0, Vec::new()),
            };
            window.push(duration_ms);
            while window.len() > DURATION_SAMPLE_WINDOW {
                window.remove(0);
            }
            let encoded = serde_json::to_string(&window).unwrap_or_else(|_| "[]".into());
            conn.execute(
                "INSERT INTO command_duration_profiles (identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, warmth, sample_count, updated_at_unix_ms, recent_duration_ms)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                 ON CONFLICT(identity_version, command_identity, executor_class, os, arch, toolchain_fingerprint, warmth) DO UPDATE SET
                   sample_count=excluded.sample_count,
                   updated_at_unix_ms=excluded.updated_at_unix_ms,
                   recent_duration_ms=excluded.recent_duration_ms",
                params![identity.version as i64, identity.key.clone(), context.executor_class.clone(),
                    context.os.clone(), context.arch.clone(), context.toolchain_fingerprint.clone(), warmth.as_str(),
                    sample_count.saturating_add(1).min(10_000) as i64,
                    newest.max(finished) as i64,
                    encoded],
            ).await?;
            Ok(())
        })
    }).await.map_err(|error| error.to_string())
}
