use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const MARKER_FILENAME: &str = "orch-stopped.json";

pub const HOW_TO_START: &str = "choose Start Cairn in the Cairn app, or run `cairn-orch start`";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorStop {
    pub at_unix_ms: u64,
    pub via: String,
}

impl OperatorStop {
    pub fn now(via: impl Into<String>) -> Self {
        Self {
            at_unix_ms: unix_time_ms(),
            via: via.into(),
        }
    }

    pub fn refusal(&self, now_unix_ms: u64) -> String {
        format!(
            "The Cairn orchestrator is stopped: a person stopped it {} via {}. Nothing starts it again until someone does so explicitly: {HOW_TO_START}.",
            self.age(now_unix_ms),
            self.via,
        )
    }

    fn age(&self, now_unix_ms: u64) -> String {
        if self.at_unix_ms == 0 {
            return "at an unrecorded time".to_string();
        }
        let seconds = now_unix_ms.saturating_sub(self.at_unix_ms) / 1_000;
        let (count, unit) = match seconds {
            0..=59 => return "just now".to_string(),
            60..=3_599 => (seconds / 60, "minute"),
            3_600..=172_799 => (seconds / 3_600, "hour"),
            _ => (seconds / 86_400, "day"),
        };
        let plural = if count == 1 { "" } else { "s" };
        format!("{count} {unit}{plural} ago")
    }
}

pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}

pub fn marker_path(data_dir: &Path) -> PathBuf {
    data_dir.join(MARKER_FILENAME)
}

pub fn record(data_dir: &Path, stop: &OperatorStop) -> Result<(), String> {
    let path = marker_path(data_dir);
    let staging = data_dir.join(format!("{MARKER_FILENAME}.tmp"));
    let encoded = serde_json::to_vec_pretty(stop)
        .map_err(|error| format!("encode operator stop: {error}"))?;
    std::fs::create_dir_all(data_dir)
        .map_err(|error| format!("create {}: {error}", data_dir.display()))?;
    std::fs::write(&staging, encoded)
        .map_err(|error| format!("write {}: {error}", staging.display()))?;
    std::fs::rename(&staging, &path).map_err(|error| format!("record {}: {error}", path.display()))
}

pub fn read(data_dir: &Path) -> Option<OperatorStop> {
    let path = marker_path(data_dir);
    match std::fs::read(&path) {
        Ok(bytes) => Some(
            serde_json::from_slice::<OperatorStop>(&bytes).unwrap_or_else(|_| OperatorStop {
                at_unix_ms: 0,
                via: format!("a stop record at {} that could not be read", path.display()),
            }),
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => Some(OperatorStop {
            at_unix_ms: 0,
            via: format!("a stop record at {} that could not be read", path.display()),
        }),
    }
}

pub fn clear(data_dir: &Path) -> Result<(), String> {
    let path = marker_path(data_dir);
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("remove {}: {error}", path.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_recorded_stop_stands_until_it_is_cleared() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read(dir.path()), None);

        let stop = OperatorStop::now("the Cairn app's quit dialog");
        record(dir.path(), &stop).unwrap();
        assert_eq!(read(dir.path()), Some(stop.clone()));
        assert_eq!(read(dir.path()), Some(stop));

        clear(dir.path()).unwrap();
        assert_eq!(read(dir.path()), None);
        clear(dir.path()).expect("clearing an absent stop is a no-op");
    }

    #[test]
    fn an_unreadable_marker_still_reads_as_stopped() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(marker_path(dir.path()), b"{ not json").unwrap();

        let stop = read(dir.path()).expect("a present marker is a stop");
        assert_eq!(stop.at_unix_ms, 0);
    }
}
