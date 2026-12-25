use super::Orchestrator;
use cairn_common::{
    executor_protocol::{StorageGuardReport, StorageWriteOrigin, LOCAL_EXECUTOR_NAME},
    volume,
};
use cairn_core_base::services::EventEmitter;
use serde::Serialize;
use std::{
    io,
    path::Path,
    sync::RwLock,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[doc(hidden)]
pub const EVENT: &str = "runner-storage-changed";
#[doc(hidden)]
pub const PERIOD: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub enum Level {
    Warning,
    Critical,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Origin {
    NoMaterialWritesObserved,
    CairnWriteActivity,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Notice {
    pub episode_id: uuid::Uuid,
    device: String,
    pub level: Level,
    pub free_bytes: u64,
    pub floor_bytes: u64,
    origin: Origin,
}

#[derive(Default)]
#[doc(hidden)]
pub struct RunnerStorage(pub RwLock<Option<Notice>>);

#[doc(hidden)]
pub struct Reading {
    pub device: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub watermark: u64,
}

#[doc(hidden)]
pub fn origin(guard: Option<&StorageGuardReport>, reading: &Reading, now_unix_ms: u64) -> Origin {
    let mut matching = guard
        .into_iter()
        .flat_map(|guard| &guard.write_coverage)
        .filter(|coverage| coverage.volume_id == reading.device);
    let (Some(coverage), None) = (matching.next(), matching.next()) else {
        return Origin::Unknown;
    };
    let fresh = coverage.observed_at_unix_ms <= now_unix_ms
        && now_unix_ms - coverage.observed_at_unix_ms <= PERIOD.as_millis() as u64;
    if !fresh
        || coverage.watermark_bytes != reading.watermark
        || coverage.threshold_bytes != volume::floor_bytes(reading.total_bytes, reading.watermark)
    {
        return Origin::Unknown;
    }
    match coverage.origin {
        StorageWriteOrigin::NoMaterialWritesObserved => Origin::NoMaterialWritesObserved,
        StorageWriteOrigin::ActivityObserved => Origin::CairnWriteActivity,
    }
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

#[doc(hidden)]
pub fn probe(db_path: &Path, watermark: u64) -> io::Result<Reading> {
    let path = db_path.canonicalize()?;
    let dir = path
        .parent()
        .ok_or_else(|| io::Error::other("database has no directory"))?;
    let device = volume::identity(dir)?;
    let space = volume::space(dir)?;
    if space.total_bytes == 0 || volume::identity(&db_path.canonicalize()?)? != device {
        return Err(io::Error::other(
            "database volume changed during the sample",
        ));
    }
    Ok(Reading {
        device,
        total_bytes: space.total_bytes,
        free_bytes: space.free_bytes,
        watermark,
    })
}

impl RunnerStorage {
    #[doc(hidden)]
    pub fn publish(
        &self,
        result: Option<(Reading, Origin)>,
        age: Duration,
        emitter: &dyn EventEmitter,
    ) {
        let Some((reading, origin)) = result.filter(|_| age <= PERIOD) else {
            return;
        };
        let mut state = self.0.write().unwrap();
        let next = notice(state.as_ref(), reading, origin);
        if *state == next {
            return;
        }
        if state.as_ref().map(|n| (n.episode_id, n.level))
            != next.as_ref().map(|n| (n.episode_id, n.level))
        {
            if let Some(n) = &next {
                tracing::warn!(episode = %n.episode_id, volume = %n.device, level = ?n.level,
                    free_bytes = n.free_bytes, floor_bytes = n.floor_bytes, origin = ?n.origin,
                    "runner database volume under storage pressure");
            } else if let Some(n) = state.as_ref() {
                tracing::info!(episode = %n.episode_id, volume = %n.device,
                    "runner database storage notice cleared");
            }
        }
        *state = next.clone();
        drop(state);
        let _ = emitter.emit(EVENT, serde_json::json!(next));
    }
}

fn notice(previous: Option<&Notice>, reading: Reading, origin: Origin) -> Option<Notice> {
    let Reading {
        device,
        total_bytes,
        free_bytes,
        watermark,
    } = reading;
    let floor_bytes = volume::floor_bytes(total_bytes, watermark);
    let margin = volume::recovery_margin_bytes(total_bytes);
    let warning = floor_bytes.saturating_add(margin.saturating_mul(2));
    let previous = previous.filter(|n| n.device == device);
    let level = if free_bytes < floor_bytes {
        Level::Critical
    } else if free_bytes <= warning
        || (previous.is_some() && free_bytes <= warning.saturating_add(margin))
    {
        Level::Warning
    } else {
        return None;
    };
    Some(Notice {
        episode_id: previous.map_or_else(uuid::Uuid::new_v4, |n| n.episode_id),
        device,
        level,
        free_bytes,
        floor_bytes,
        origin,
    })
}

pub fn snapshot(orch: &Orchestrator) -> Option<Notice> {
    orch.runner_storage.0.read().unwrap().clone()
}

pub(crate) fn spawn(orch: &Orchestrator) {
    let path = orch.db.local.path().to_owned();
    let config = orch.config_dir.clone();
    let storage = orch.runner_storage.clone();
    let emitter = orch.services.emitter.clone();
    let fleet = orch.fleet.clone();
    orch.spawn_detached(async move {
        let mut ticks = tokio::time::interval(PERIOD);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            let path = path.clone();
            let config = config.clone();
            let start = Instant::now();
            let reading = tokio::task::spawn_blocking(move || {
                let watermark = crate::config::settings::load_fleet(&config)
                    .effective_executor_policy(LOCAL_EXECUTOR_NAME)
                    .free_disk_watermark_bytes;
                probe(&path, watermark)
            })
            .await;
            let reading = reading.ok().and_then(Result::ok).map(|reading| {
                let health = fleet.colocated_maintenance_health();
                let guard = health
                    .as_deref()
                    .and_then(|h| h.machine.storage_guard.as_ref());
                let origin = origin(guard, &reading, unix_now_ms());
                (reading, origin)
            });
            storage.publish(reading, start.elapsed(), emitter.as_ref());
        }
    });
}
