use cairn_core_base::storage::LocalDb;
use cairn_db::storage::rebuilds::{RebuildRecord, RebuildStall};
use serde::Serialize;
use std::path::{Path, PathBuf};

#[doc(hidden)]
pub const BUILD_LOG: &str = "build.log";
const TAIL_BYTES: u64 = 64 * 1024;
const MAX_TAIL_LINES: usize = 50;
const MAX_LISTED: usize = 50;

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RebuildPhaseView {
    pub name: String,
    pub started: Option<String>,
    pub ended: Option<String>,
    pub outcome: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RebuildView {
    pub id: String,
    pub status: String,
    pub outcome: Option<String>,
    pub summary: Option<String>,
    pub request_id: Option<String>,
    pub version: Option<String>,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
    pub phases: Vec<RebuildPhaseView>,
    pub stall: Option<RebuildStall>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub relaunch_waiting_for: Vec<RelaunchWaitView>,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RelaunchWaitView {
    pub request: String,
    pub started_at_unix_ms: i64,
    pub deadline_unix_ms: i64,
}

fn relaunch_waiting_for(row: &RebuildRecord) -> Vec<RelaunchWaitView> {
    let waiting = row
        .phases
        .last()
        .is_some_and(|phase| phase.name == "relaunch-wait" && phase.ended.is_none());
    if row.outcome.is_some() || !waiting {
        return Vec::new();
    }
    row.facts
        .get("relaunchWaitingFor")
        .and_then(|held| serde_json::from_value(held.clone()).ok())
        .unwrap_or_default()
}

fn view(row: RebuildRecord) -> RebuildView {
    let launched_at = row
        .launch
        .as_ref()
        .and_then(|launch| chrono::DateTime::from_timestamp(launch.recorded_at, 0))
        .map(|at| at.to_rfc3339());
    let started_at = row
        .phases
        .iter()
        .find_map(|phase| phase.started.clone())
        .or(launched_at);
    let ended_at = row
        .events
        .iter()
        .rev()
        .find(|event| event["type"] == "outcome")
        .and_then(|event| event["at"].as_str())
        .map(str::to_string);
    let relaunch_waiting_for = relaunch_waiting_for(&row);
    RebuildView {
        relaunch_waiting_for,
        id: row.id,
        status: row.status,
        outcome: row.outcome,
        summary: row.summary,
        request_id: row.request_id,
        version: row.version,
        started_at,
        ended_at,
        phases: row
            .phases
            .into_iter()
            .map(|phase| RebuildPhaseView {
                name: phase.name,
                started: phase.started,
                ended: phase.ended,
                outcome: phase.outcome,
            })
            .collect(),
        stall: row.stall,
    }
}

pub async fn list(db: &LocalDb, limit: usize) -> Result<Vec<RebuildView>, String> {
    let rows = db
        .list_rebuilds(Some(limit.clamp(1, MAX_LISTED)), 0)
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows.into_iter().map(view).collect())
}

fn ledger_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 200
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub async fn build_log_tail(
    db: &LocalDb,
    rebuilds: &Path,
    id: &str,
    lines: usize,
) -> Result<Option<Vec<String>>, String> {
    if !ledger_identifier(id) {
        return Err(format!("{id:?} is not a rebuild identifier"));
    }
    let acting = db
        .get_rebuild(id)
        .await
        .map_err(|error| error.to_string())?
        .is_some_and(|row| row.status == "acting");
    if !acting {
        return Ok(None);
    }
    let path = rebuilds.join(id).join(BUILD_LOG);
    let lines = lines.clamp(1, MAX_TAIL_LINES);
    tokio::task::spawn_blocking(move || read_tail(&path, lines))
        .await
        .map_err(|error| error.to_string())?
        .map(Some)
}

#[doc(hidden)]
pub fn read_tail(path: &PathBuf, lines: usize) -> Result<Vec<String>, String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = match options.open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(error) => return Err(format!("could not open the build log: {error}")),
    };
    let metadata = file
        .metadata()
        .map_err(|error| format!("could not read the build log: {error}"))?;
    if !metadata.is_file() {
        return Err("the build log is not a regular file".into());
    }
    let start = metadata.len().saturating_sub(TAIL_BYTES);
    file.seek(SeekFrom::Start(start))
        .map_err(|error| format!("could not read the build log: {error}"))?;
    let mut bytes = Vec::new();
    file.take(TAIL_BYTES)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("could not read the build log: {error}"))?;
    let text = String::from_utf8_lossy(&bytes);
    let mut rows = text.split('\n');
    if start > 0 {
        rows.next();
    }
    Ok(last_lines(rows, lines))
}

fn last_lines<'a>(rows: impl Iterator<Item = &'a str>, lines: usize) -> Vec<String> {
    let mut shown: Vec<String> = rows
        .map(terminal_line)
        .filter(|line| !line.is_empty())
        .collect();
    let skip = shown.len().saturating_sub(lines);
    shown.drain(..skip);
    shown
}

#[doc(hidden)]
pub fn terminal_line(raw: &str) -> String {
    let raw = raw.trim_end_matches('\r');
    let frame = raw.rsplit('\r').next().unwrap_or(raw);
    let mut out = String::with_capacity(frame.len());
    let mut chars = frame.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\u{1b}' => match chars.next() {
                Some('[') => {
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    while let Some(next) = chars.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                _ => {}
            },
            '\t' => out.push(' '),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out.trim_end().to_string()
}
