use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use crate::bloom::{replay, HistoryEvent, Observations, Rename, Replay, ReplayConfig};

use crate::HISTORY_DAYS;

const DAY_SECS: i64 = 86_400;

fn git(repo: &Path, args: &[&str]) -> Result<Vec<u8>, String> {
    let output = cairn_common::spawn::command("git")
        .current_dir(repo)
        .args(["-c", "log.showSignature=false"])
        .args(args)
        .output()
        .map_err(|error| format!("spawning git: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed: {}",
            args.first().unwrap_or(&""),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(output.stdout)
}

fn commit_line(line: &str) -> Result<(String, i64), String> {
    line.trim()
        .split_once(' ')
        .and_then(|(id, time)| Some((id.to_string(), time.parse().ok()?)))
        .ok_or_else(|| format!("unreadable git log record {line:?}"))
}

fn spine(repo: &Path, head: &str) -> Result<Vec<(String, i64)>, String> {
    let listed = git(
        repo,
        &[
            "log",
            "--first-parent",
            "--reverse",
            "--format=%H %ct",
            head,
        ],
    )?;
    String::from_utf8_lossy(&listed)
        .lines()
        .map(commit_line)
        .collect()
}

fn cutoff(spine: &[(String, i64)]) -> i64 {
    spine.iter().map(|(_, time)| *time).max().unwrap_or(0) + 1
}

fn events(repo: &Path, spine: &[(String, i64)], from: usize) -> Result<Vec<HistoryEvent>, String> {
    let (Some((head, _)), true) = (spine.last(), from < spine.len()) else {
        return Ok(Vec::new());
    };
    let range = match from.checked_sub(1) {
        Some(before) => format!("{}..{head}", spine[before].0),
        None => head.clone(),
    };
    let log = git(
        repo,
        &[
            "log",
            "--first-parent",
            "-m",
            "-M",
            "-l1000",
            "--name-status",
            "-z",
            "--format=%x01%H %ct",
            &range,
        ],
    )?;
    let mut changes = HashMap::new();
    for record in log.split(|byte| *byte == 1).skip(1) {
        let record = String::from_utf8_lossy(record);
        let mut fields = record
            .split('\0')
            .map(|field| field.trim_start_matches('\n'))
            .filter(|field| !field.is_empty());
        let (id, _) = commit_line(fields.next().unwrap_or(""))?;
        changes.insert(id, touched(&mut fields)?);
    }
    Ok(spine[from..]
        .iter()
        .map(|(id, time)| {
            let (touched, renames) = changes.remove(id).unwrap_or_default();
            HistoryEvent {
                commit: id.clone(),
                timestamp: *time,
                touched,
                renames,
                observations: Observations::default(),
            }
        })
        .collect())
}

fn touched<'a>(
    fields: &mut impl Iterator<Item = &'a str>,
) -> Result<(Vec<String>, Vec<Rename>), String> {
    let mut touched = Vec::new();
    let mut renames = Vec::new();
    let mut renamed = BTreeSet::new();
    while let Some(status) = fields.next() {
        let mut path = || {
            fields
                .next()
                .map(str::to_string)
                .ok_or_else(|| format!("git log status {status:?} names no path"))
        };
        let first = path()?;
        match status.as_bytes()[0] {
            // WHY: git reports a file split into several as copies plus one rename even
            // without -C, and a replay refuses overlapping rename pairs.
            b'R' => {
                let to = path()?;
                if renamed.contains(&first) || renamed.contains(&to) || first == to {
                    touched.push(to);
                } else {
                    renamed.insert(first.clone());
                    renamed.insert(to.clone());
                    renames.push(Rename { from: first, to });
                }
            }
            b'C' => touched.push(path()?),
            _ => touched.push(first),
        }
    }
    for rename in &renames {
        if !crate::is_code(&rename.from) && crate::is_code(&rename.to) {
            touched.push(rename.to.clone());
        }
    }
    touched.retain(|path| crate::is_code(path));
    renames.retain(|rename| crate::is_code(&rename.from) && crate::is_code(&rename.to));
    Ok((touched, renames))
}

pub(crate) fn replayed(repo: &Path, head: &str) -> Result<Replay, String> {
    replay_spine(repo, &spine(repo, head)?)
}

fn replay_spine(repo: &Path, spine: &[(String, i64)]) -> Result<Replay, String> {
    let cutoff = cutoff(spine);
    let start = cutoff - i64::from(HISTORY_DAYS) * DAY_SECS;
    let from = spine
        .iter()
        .position(|(_, time)| *time >= start)
        .unwrap_or(spine.len());
    replay(
        &events(repo, spine, from)?,
        cutoff,
        HISTORY_DAYS,
        &ReplayConfig::default(),
    )
    .map_err(|error| error.to_string())
}

pub(crate) fn advanced(
    repo: &Path,
    previous: &Replay,
    from: &str,
    head: &str,
) -> Result<Replay, String> {
    let spine = spine(repo, head)?;
    if let Some(at) = spine.iter().position(|(id, _)| id == from) {
        let mut next = previous.clone();
        if next
            .advance(&events(repo, &spine, at + 1)?, cutoff(&spine))
            .is_ok()
        {
            return Ok(next);
        }
    }
    replay_spine(repo, &spine)
}
