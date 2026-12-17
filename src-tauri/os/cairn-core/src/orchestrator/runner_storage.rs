//! The runner's database volume is observable without an attached executor or a database write.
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

const EVENT: &str = "runner-storage-changed";
const PERIOD: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Level {
    Warning,
    Critical,
}

/// What the colocated executor's write evidence says about the database's
/// volume. Neither known origin names a destination: write counters show that
/// workloads able to reach the volume wrote, not where.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Origin {
    /// Every Cairn workload that can write to the volume is covered and quiet.
    NoMaterialWritesObserved,
    /// A Cairn workload that can write to the volume wrote above its budget.
    CairnWriteActivity,
    /// No fresh reading from the colocated executor for this volume and floor.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Notice {
    episode_id: uuid::Uuid,
    device: String,
    level: Level,
    free_bytes: u64,
    floor_bytes: u64,
    origin: Origin,
}

#[derive(Default)]
pub(crate) struct RunnerStorage(RwLock<Option<Notice>>);

struct Reading {
    device: String,
    total_bytes: u64,
    free_bytes: u64,
    watermark: u64,
}

/// The colocated executor's summary for exactly this reading's volume and
/// floor, observed within the runner's own sampling period. Anything else, a
/// remote executor's report included, is not evidence about this volume.
fn origin(guard: Option<&StorageGuardReport>, reading: &Reading, now_unix_ms: u64) -> Origin {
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

fn probe(db_path: &Path, watermark: u64) -> io::Result<Reading> {
    // Resolve the actual open database's filename, including a final symlink.
    // If it disappears, do not fall back to an ancestor on another volume.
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
    fn publish(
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
            // At most one probe in flight, even if a filesystem stops answering.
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::services::testing::CapturingEmitter;

    #[test]
    fn scripted_database_pressure_publishes_without_a_db_or_executor() {
        let storage = RunnerStorage::default();
        let emitter = CapturingEmitter::new();
        let sample = |device: &str, free_bytes| {
            storage.publish(
                Some((
                    Reading {
                        device: device.into(),
                        total_bytes: 1_000,
                        free_bytes,
                        watermark: 200,
                    },
                    Origin::Unknown,
                )),
                Duration::ZERO,
                &emitter,
            );
        };

        sample("db-A", 130);
        assert!(!emitter.has_event(EVENT));
        sample("db-A", 120);
        let first = storage.0.read().unwrap().clone().unwrap();
        assert_eq!(first.level, Level::Warning);
        assert_eq!(first.floor_bytes, 100);
        sample("db-A", 99);
        sample("db-A", 101);
        sample("db-A", 130);
        assert_eq!(
            storage.0.read().unwrap().as_ref().unwrap().episode_id,
            first.episode_id
        );

        // A failed or expired reading never becomes a healthy one.
        storage.publish(None, Duration::ZERO, &emitter);
        storage.publish(
            Some((
                Reading {
                    device: "db-A".into(),
                    total_bytes: 1_000,
                    free_bytes: 900,
                    watermark: 200,
                },
                Origin::Unknown,
            )),
            PERIOD + Duration::from_millis(1),
            &emitter,
        );
        assert_eq!(emitter.events_named(EVENT).len(), 4);
        assert_eq!(storage.0.read().unwrap().as_ref().unwrap().free_bytes, 130);
        sample("db-A", 131);
        assert!(storage.0.read().unwrap().is_none());

        // Jump straight from normal to critical and replace, not reuse, the
        // episode when the database moves to another device under pressure.
        sample("db-A", 80);
        sample("db-B", 80);
        let events = emitter.events_named(EVENT);
        assert!(events[4].is_null());
        assert_eq!(events[5]["level"], "critical");
        assert_eq!(events[6]["device"], "db-B");
        assert_ne!(events[5]["episodeId"], events[6]["episodeId"]);
        assert_eq!(events[6], serde_json::json!(*storage.0.read().unwrap()));
        assert_eq!(events[6]["origin"], "unknown");
    }

    #[test]
    fn origin_needs_one_fresh_summary_for_the_same_volume_and_floor() {
        use cairn_common::executor_protocol::StorageWriteCoverage;
        let now = 1_000_000;
        let reading = || Reading {
            device: "dev:7".into(),
            total_bytes: 1_000,
            free_bytes: 90,
            watermark: 200,
        };
        let quiet = StorageWriteCoverage {
            volume_id: "dev:7".into(),
            watermark_bytes: 200,
            threshold_bytes: 100,
            observed_at_unix_ms: now - PERIOD.as_millis() as u64,
            origin: StorageWriteOrigin::NoMaterialWritesObserved,
        };
        let judge = |coverage: Vec<StorageWriteCoverage>| {
            let guard = StorageGuardReport {
                write_coverage: coverage,
                ..Default::default()
            };
            origin(Some(&guard), &reading(), now)
        };

        assert_eq!(judge(vec![quiet.clone()]), Origin::NoMaterialWritesObserved);
        let active = StorageWriteCoverage {
            origin: StorageWriteOrigin::ActivityObserved,
            ..quiet.clone()
        };
        assert_eq!(judge(vec![active.clone()]), Origin::CairnWriteActivity);

        // No colocated report, or one with nothing for this volume.
        assert_eq!(origin(None, &reading(), now), Origin::Unknown);
        assert_eq!(judge(vec![]), Origin::Unknown);
        for unmatched in [
            StorageWriteCoverage {
                volume_id: "dev:8".into(),
                ..quiet.clone()
            },
            StorageWriteCoverage {
                watermark_bytes: 300,
                ..quiet.clone()
            },
            StorageWriteCoverage {
                threshold_bytes: 99,
                ..quiet.clone()
            },
            StorageWriteCoverage {
                observed_at_unix_ms: now - PERIOD.as_millis() as u64 - 1,
                ..quiet.clone()
            },
            StorageWriteCoverage {
                observed_at_unix_ms: now + 1,
                ..quiet.clone()
            },
        ] {
            assert_eq!(
                judge(vec![unmatched.clone()]),
                Origin::Unknown,
                "{unmatched:?}"
            );
        }
        // Two summaries for one volume contradict or duplicate each other.
        assert_eq!(judge(vec![quiet.clone(), active]), Origin::Unknown);

        let storage = RunnerStorage::default();
        let emitter = CapturingEmitter::new();
        storage.publish(
            Some((reading(), Origin::NoMaterialWritesObserved)),
            Duration::ZERO,
            &emitter,
        );
        assert_eq!(
            emitter.events_named(EVENT)[0]["origin"],
            "noMaterialWritesObserved"
        );
    }

    #[test]
    fn probe_resolves_the_database_and_does_not_sample_a_missing_file() {
        let temp = tempfile::tempdir().unwrap();
        let file = temp.path().join("runner.db");
        assert!(probe(&file, 200).is_err());
        std::fs::write(&file, []).unwrap();
        let reading = probe(&file, 200).unwrap();
        assert_eq!(reading.device, volume::identity(temp.path()).unwrap());
        assert_eq!(reading.watermark, 200);
        assert!(reading.total_bytes > 0);
    }
}
