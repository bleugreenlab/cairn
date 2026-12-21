use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

pub const LEDGER_FILENAME: &str = "deliberate-exits.json";

pub const KEEP_FOR_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

pub const KEEP_AT_MOST: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliberateExitKind {
    DatabaseWriteSelfRestart,
    TransportOutage,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliberateExit {
    pub id: String,
    pub kind: DeliberateExitKind,
    pub at_unix_ms: u64,
    pub pid: u32,
    pub sentence: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stuck_for_ms: Option<u64>,
    #[serde(default)]
    pub detail: serde_json::Value,
}

impl DeliberateExit {
    pub fn new(kind: DeliberateExitKind, id: String, sentence: String) -> Self {
        Self {
            id,
            kind,
            at_unix_ms: unix_time_ms(),
            pid: std::process::id(),
            sentence,
            cause: None,
            stuck_for_ms: None,
            detail: serde_json::Value::Null,
        }
    }
}

pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}

pub fn ledger_path(data_dir: &Path) -> PathBuf {
    data_dir.join(LEDGER_FILENAME)
}

pub fn read(data_dir: &Path) -> Result<Vec<DeliberateExit>, String> {
    let path = ledger_path(data_dir);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|error| format!("{} could not be parsed: {error}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(format!("{} could not be read: {error}", path.display())),
    }
}

pub fn retained(mut entries: Vec<DeliberateExit>, now_unix_ms: u64) -> Vec<DeliberateExit> {
    entries.retain(|entry| now_unix_ms.saturating_sub(entry.at_unix_ms) < KEEP_FOR_MS);
    entries.sort_by_key(|entry| entry.at_unix_ms);
    let excess = entries.len().saturating_sub(KEEP_AT_MOST);
    entries.drain(..excess);
    entries
}

pub fn recent(entries: &[DeliberateExit], now_unix_ms: u64) -> Vec<DeliberateExit> {
    let mut recent = retained(entries.to_vec(), now_unix_ms);
    recent.reverse();
    recent
}

pub fn last_self_restart_at(entries: &[DeliberateExit]) -> Option<u64> {
    entries
        .iter()
        .filter(|entry| entry.kind == DeliberateExitKind::DatabaseWriteSelfRestart)
        .map(|entry| entry.at_unix_ms)
        .max()
}

pub fn append(data_dir: &Path, entry: DeliberateExit) -> Result<(), String> {
    let existing = match read(data_dir) {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!("Replacing an unreadable deliberate-exit ledger: {error}");
            Vec::new()
        }
    };
    let now = entry.at_unix_ms.max(unix_time_ms());
    let mut entries = existing;
    entries.push(entry);
    let entries = retained(entries, now);
    let encoded = serde_json::to_vec_pretty(&entries)
        .map_err(|error| format!("encode the deliberate-exit ledger: {error}"))?;
    let path = ledger_path(data_dir);
    let staged = data_dir.join(format!("{LEDGER_FILENAME}.{}.tmp", std::process::id()));
    std::fs::write(&staged, encoded)
        .and_then(|()| std::fs::rename(&staged, &path))
        .map_err(|error| {
            let _ = std::fs::remove_file(&staged);
            format!("write {}: {error}", path.display())
        })
}

#[derive(Debug, Clone, PartialEq)]
pub enum LedgerAtBoot {
    Read(Vec<DeliberateExit>),
    Unreadable(String),
}

impl LedgerAtBoot {
    pub fn entries(&self) -> &[DeliberateExit] {
        match self {
            Self::Read(entries) => entries,
            Self::Unreadable(_) => &[],
        }
    }
}

static AT_BOOT: OnceLock<LedgerAtBoot> = OnceLock::new();

pub fn load_at_boot(data_dir: &Path) -> &'static LedgerAtBoot {
    AT_BOOT.get_or_init(|| match read(data_dir) {
        Ok(entries) => LedgerAtBoot::Read(entries),
        Err(error) => {
            tracing::warn!("The deliberate-exit ledger is unreadable: {error}");
            LedgerAtBoot::Unreadable(error)
        }
    })
}

pub fn at_boot() -> Option<&'static LedgerAtBoot> {
    AT_BOOT.get()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, kind: DeliberateExitKind, at: u64) -> DeliberateExit {
        DeliberateExit {
            id: id.to_owned(),
            kind,
            at_unix_ms: at,
            pid: 7,
            sentence: format!("exit {id}"),
            cause: None,
            stuck_for_ms: Some(1),
            detail: serde_json::json!({ "restart_id": id }),
        }
    }

    #[test]
    fn the_ledger_survives_reads_and_appends_in_order() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read(dir.path()), Ok(Vec::new()));
        let first = DeliberateExit::new(
            DeliberateExitKind::DatabaseWriteSelfRestart,
            "a".into(),
            "restarted".into(),
        );
        append(dir.path(), first.clone()).unwrap();
        assert_eq!(read(dir.path()).unwrap(), vec![first.clone()]);
        assert_eq!(read(dir.path()).unwrap(), vec![first.clone()]);
        let second = DeliberateExit::new(
            DeliberateExitKind::TransportOutage,
            "b".into(),
            "aborted".into(),
        );
        append(dir.path(), second.clone()).unwrap();
        let entries = read(dir.path()).unwrap();
        assert_eq!(entries, vec![first.clone(), second.clone()]);
        assert_eq!(last_self_restart_at(&entries), Some(first.at_unix_ms));
        assert_eq!(
            recent(&entries, unix_time_ms())
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            vec!["b", "a"]
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(leftovers, vec![LEDGER_FILENAME]);
    }

    #[test]
    fn entries_past_a_week_or_past_the_count_are_dropped() {
        let now = 100 * KEEP_FOR_MS;
        let kind = DeliberateExitKind::DatabaseWriteSelfRestart;
        let kept = retained(
            vec![
                entry("old", kind, now - KEEP_FOR_MS),
                entry("fresh", kind, now - KEEP_FOR_MS + 1),
            ],
            now,
        );
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].id, "fresh");

        let many: Vec<_> = (0..KEEP_AT_MOST as u64 + 5)
            .map(|n| entry(&n.to_string(), kind, now - 1_000 + n))
            .collect();
        let kept = retained(many, now);
        assert_eq!(kept.len(), KEEP_AT_MOST);
        assert_eq!(kept[0].id, "5", "the oldest go first");
    }

    #[test]
    fn an_unreadable_ledger_is_reported_then_replaced() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(ledger_path(dir.path()), b"{ not json").unwrap();
        assert!(read(dir.path())
            .unwrap_err()
            .contains("could not be parsed"));
        let fresh = DeliberateExit::new(
            DeliberateExitKind::DatabaseWriteSelfRestart,
            "c".into(),
            "restarted".into(),
        );
        append(dir.path(), fresh.clone()).unwrap();
        assert_eq!(read(dir.path()).unwrap(), vec![fresh]);
    }
}
