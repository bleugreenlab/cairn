//! Execution snapshots store each skill's prompt once.
//!
//! A snapshot names the skills its agents had when it was taken. It used to
//! copy each one's full text, and a recipe execution names every skill in the
//! library, so about 92% of `executions.snapshot` was the same few dozen texts
//! repeated: on the 11-29 store, 29,218 copies (305 MB) in the newest 1,500
//! executions were 69 distinct texts (0.9 MB). Now a skill's prompt is stored
//! as its sha256 ([`SkillPrompt::Shared`]) and the text lives once in
//! `snapshot_skill_prompts`.
//!
//! # One form, written two ways
//!
//! The writers that put a skill into a snapshot from configuration call
//! [`share_skill_prompts`] before they serialize it. Snapshots written before
//! are brought to the same form by a one-time walk over `executions`
//! ([`share_page`], driven by `cairn-core`'s `skill_prompt_sharing` at boot),
//! which compare-and-swaps each row on the exact text it read, so a row a
//! writer changed in between keeps what its writer stored.
//!
//! The inline form stays valid forever. A snapshot no writer shared reads
//! exactly as before, and one in a team replica, whose schema has no prompt
//! table, is always inline: sharing is a no-op on any database without the
//! private lineage. A loaded snapshot keeps its references when it is written
//! back, so nothing reads the text in the hot paths: the runtime reads an
//! agent's skills from configuration, never from the snapshot.
//!
//! # Where the text is read back
//!
//! What carries a snapshot out of this database inlines it
//! ([`inline_skill_prompts`], [`inline_snapshot_text`]): project export, which
//! must stand alone, and move to team, whose replica has no prompt table. A
//! reference whose text is missing is an error there, never a dropped skill.
//! Every other reader sees the reference: the issue resource lists skills by
//! id and name, and the app's snapshot editor reads only the recipe and
//! agents.
//!
//! # Cost
//!
//! A writer's share is one primary-key read of the snapshot's prompt hashes,
//! and a write only for a text this database has never stored. A walk page
//! holds at most [`PAGE_ROWS`] rows and [`PAGE_BYTES`] of snapshot text past
//! its first row: a fold's work follows the bytes a page's writes free, as
//! with packed-history drain pages.

use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};

use cairn_domain::{ExecutionSnapshot, SkillPrompt, SKILL_PROMPT_KEY, SKILL_PROMPT_SHA256_KEY};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};

use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::Value;

/// Rows one walk page reads at most.
pub const PAGE_ROWS: usize = 8;
/// Snapshot text one walk page reads at most, past its first row. A snapshot
/// that copied the whole library runs to about 350 KB, the largest to 3.7 MB.
pub const PAGE_BYTES: usize = 1024 * 1024;

/// The sha256 a shared prompt is stored under.
pub fn prompt_sha256(prompt: &str) -> String {
    super::history_pack::hex(&Sha256::digest(prompt.as_bytes()))
}

/// Whether this database holds `snapshot_skill_prompts`. The table is in the
/// private lineage, like the history catalog this capability is loaded from.
fn stores_prompts(db: &LocalDb) -> bool {
    db.has_history_catalog()
}

fn placeholders(from: usize, count: usize) -> String {
    (from..from + count)
        .map(|at| format!("?{at}"))
        .collect::<Vec<_>>()
        .join(", ")
}

const INSERT_PROMPT: &str =
    "INSERT OR IGNORE INTO snapshot_skill_prompts (sha256, prompt) VALUES (?1, ?2)";

/// Store the texts of `prompts` (sha256 -> text) this database does not hold
/// yet: one read, and a write only for a text it has never seen.
async fn store_prompts(db: &LocalDb, prompts: BTreeMap<String, String>) -> DbResult<()> {
    if prompts.is_empty() {
        return Ok(());
    }
    let shas: Vec<Value> = prompts.keys().cloned().map(Value::Text).collect();
    let known: HashSet<String> = db
        .query_all(
            format!(
                "SELECT sha256 FROM snapshot_skill_prompts WHERE sha256 IN ({})",
                placeholders(1, shas.len())
            ),
            shas,
            |row| row.text(0),
        )
        .await?
        .into_iter()
        .collect();
    let missing: Vec<(String, String)> = prompts
        .into_iter()
        .filter(|(sha, _)| !known.contains(sha))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    db.write(move |conn| {
        let missing = missing.clone();
        Box::pin(async move {
            for (sha, prompt) in &missing {
                conn.execute(
                    INSERT_PROMPT,
                    vec![Value::Text(sha.clone()), Value::Text(prompt.clone())],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

/// Store `snapshot`'s inline skill prompts and replace each with its
/// reference. A no-op on a database without the prompt table.
pub async fn share_skill_prompts(db: &LocalDb, snapshot: &mut ExecutionSnapshot) -> DbResult<()> {
    if !stores_prompts(db) {
        return Ok(());
    }
    let mut prompts = BTreeMap::new();
    for skill in snapshot.skills.values() {
        if let SkillPrompt::Inline { prompt } = &skill.prompt {
            prompts.insert(prompt_sha256(prompt), prompt.clone());
        }
    }
    if prompts.is_empty() {
        return Ok(());
    }
    store_prompts(db, prompts).await?;
    for skill in snapshot.skills.values_mut() {
        if let SkillPrompt::Inline { prompt } = &skill.prompt {
            skill.prompt = SkillPrompt::Shared {
                prompt_sha256: prompt_sha256(prompt),
            };
        }
    }
    Ok(())
}

/// Every reference in `snapshot` with its text, read from `db`.
pub async fn inline_skill_prompts(db: &LocalDb, snapshot: &mut ExecutionSnapshot) -> DbResult<()> {
    let shas: Vec<String> = snapshot
        .skills
        .values()
        .filter_map(|skill| match &skill.prompt {
            SkillPrompt::Shared { prompt_sha256 } => Some(prompt_sha256.clone()),
            SkillPrompt::Inline { .. } => None,
        })
        .collect();
    if shas.is_empty() {
        return Ok(());
    }
    let texts = load_prompts(db, shas).await?;
    for skill in snapshot.skills.values_mut() {
        if let SkillPrompt::Shared { prompt_sha256 } = &skill.prompt {
            let prompt = texts
                .get(prompt_sha256)
                .cloned()
                .ok_or_else(|| missing(prompt_sha256))?;
            skill.prompt = SkillPrompt::Inline { prompt };
        }
    }
    Ok(())
}

/// [`inline_skill_prompts`] over stored snapshot text: `json` unchanged when
/// it names no reference (or is not a snapshot), otherwise with each one's
/// text in place of its reference.
pub async fn inline_snapshot_text(db: &LocalDb, json: &str) -> DbResult<String> {
    if !json.contains(SKILL_PROMPT_SHA256_KEY) {
        return Ok(json.to_string());
    }
    let Ok(mut value) = serde_json::from_str::<Json>(json) else {
        return Ok(json.to_string());
    };
    let Some(skills) = value.get_mut("skills").and_then(Json::as_object_mut) else {
        return Ok(json.to_string());
    };
    let shas: Vec<String> = skills
        .values()
        .filter_map(|skill| {
            skill
                .get(SKILL_PROMPT_SHA256_KEY)?
                .as_str()
                .map(str::to_string)
        })
        .collect();
    if shas.is_empty() {
        return Ok(json.to_string());
    }
    let texts = load_prompts(db, shas).await?;
    for skill in skills.values_mut() {
        let Some(object) = skill.as_object_mut() else {
            continue;
        };
        let Some(Json::String(sha)) = object.remove(SKILL_PROMPT_SHA256_KEY) else {
            continue;
        };
        let prompt = texts.get(&sha).cloned().ok_or_else(|| missing(&sha))?;
        object.insert(SKILL_PROMPT_KEY.to_string(), Json::String(prompt));
    }
    serde_json::to_string(&value).map_err(|error| DbError::internal(error.to_string()))
}

fn missing(sha: &str) -> DbError {
    DbError::internal(format!(
        "skill prompt {sha} is named by a snapshot but not stored"
    ))
}

async fn load_prompts(db: &LocalDb, shas: Vec<String>) -> DbResult<BTreeMap<String, String>> {
    let unique: Vec<Value> = shas
        .into_iter()
        .collect::<HashSet<_>>()
        .into_iter()
        .map(Value::Text)
        .collect();
    Ok(db
        .query_all(
            format!(
                "SELECT sha256, prompt FROM snapshot_skill_prompts WHERE sha256 IN ({})",
                placeholders(1, unique.len())
            ),
            unique,
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await?
        .into_iter()
        .collect())
}

/// `json` with every inline skill prompt replaced by its reference, and the
/// texts by sha256; `None` when it holds no inline prompt or is not a
/// snapshot. Keys come back in sorted order: the snapshot decodes to the same
/// value, which is what every reader reads.
pub fn shared_form(json: &str) -> Option<(String, BTreeMap<String, String>)> {
    let mut value: Json = serde_json::from_str(json).ok()?;
    let skills = value.get_mut("skills")?.as_object_mut()?;
    let mut prompts = BTreeMap::new();
    for skill in skills.values_mut() {
        let Some(object) = skill.as_object_mut() else {
            continue;
        };
        if !object.get(SKILL_PROMPT_KEY).is_some_and(Json::is_string) {
            continue;
        }
        let Some(Json::String(prompt)) = object.remove(SKILL_PROMPT_KEY) else {
            continue;
        };
        let sha = prompt_sha256(&prompt);
        object.insert(
            SKILL_PROMPT_SHA256_KEY.to_string(),
            Json::String(sha.clone()),
        );
        prompts.insert(sha, prompt);
    }
    if prompts.is_empty() {
        return None;
    }
    Some((serde_json::to_string(&value).ok()?, prompts))
}

/// Where the one-time walk stands: its cursor, and whether it has finished.
pub async fn sharing_state(db: &LocalDb) -> DbResult<(i64, bool)> {
    db.query_one(
        "SELECT cursor_rowid, completed_at IS NOT NULL FROM skill_prompt_sharing_state WHERE id = 1",
        (),
        |row| Ok((row.i64(0)?, row.i64(1)? != 0)),
    )
    .await
}

/// Record that the walk reached the end; every later start is one read.
pub async fn complete_sharing(db: &LocalDb) -> DbResult<()> {
    db.execute(
        "UPDATE skill_prompt_sharing_state SET completed_at = unixepoch() WHERE id = 1",
        (),
    )
    .await
    .map(|_| ())
}

/// What one walk page did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SharingPage {
    pub rows_read: usize,
    pub rewritten: usize,
    /// Rows a writer changed between this page's read and its write.
    pub contended: usize,
    /// Sizes of the rewritten rows' snapshots, before and after.
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// The page reached the end of the table.
    pub done: bool,
    pub read: Duration,
    pub write: Duration,
}

struct Rewrite {
    rowid: i64,
    read: String,
    shared: String,
}

/// One page of the walk from `after`: read up to [`PAGE_ROWS`] snapshots (and
/// [`PAGE_BYTES`] past the first), then in one write store their prompts,
/// compare-and-swap each row that held one, and move the cursor past the page.
/// Returns the page and the new cursor.
pub async fn share_page(db: &LocalDb, after: i64) -> DbResult<(SharingPage, i64)> {
    let started = Instant::now();
    let read: Vec<(i64, String)> = db
        .read(move |conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT rowid, snapshot FROM executions
                          WHERE rowid > ?1 AND snapshot IS NOT NULL ORDER BY rowid LIMIT ?2",
                        vec![Value::Integer(after), Value::Integer(PAGE_ROWS as i64)],
                    )
                    .await?;
                let mut page = Vec::new();
                let mut bytes = 0usize;
                while let Some(row) = rows.next().await? {
                    let text = row.text(1)?;
                    bytes += text.len();
                    page.push((row.i64(0)?, text));
                    if bytes >= PAGE_BYTES {
                        break;
                    }
                }
                drop(rows);
                Ok::<_, DbError>(page)
            })
        })
        .await?;
    let mut page = SharingPage {
        rows_read: read.len(),
        // A page cut by its byte bound is not the end, whatever its length.
        done: read.len() < PAGE_ROWS
            && read.iter().map(|(_, text)| text.len()).sum::<usize>() < PAGE_BYTES,
        read: started.elapsed(),
        ..SharingPage::default()
    };
    let Some(cursor) = read.last().map(|(rowid, _)| *rowid) else {
        page.done = true;
        return Ok((page, after));
    };
    let mut prompts = BTreeMap::new();
    let rewrites: Vec<Rewrite> = read
        .into_iter()
        .filter_map(|(rowid, read)| {
            let (shared, texts) = shared_form(&read)?;
            prompts.extend(texts);
            Some(Rewrite {
                rowid,
                read,
                shared,
            })
        })
        .collect();
    let writing = Instant::now();
    let rewrites = std::sync::Arc::new(rewrites);
    let prompts = std::sync::Arc::new(prompts);
    let (written, contended, before, after_bytes) = db
        .write(move |conn| {
            let rewrites = rewrites.clone();
            let prompts = prompts.clone();
            Box::pin(async move {
                for (sha, prompt) in prompts.iter() {
                    conn.execute(
                        INSERT_PROMPT,
                        vec![Value::Text(sha.clone()), Value::Text(prompt.clone())],
                    )
                    .await?;
                }
                let (mut written, mut contended) = (0usize, 0usize);
                let (mut before, mut after) = (0u64, 0u64);
                for rewrite in rewrites.iter() {
                    let changed = conn
                        .execute(
                            "UPDATE executions SET snapshot = ?1 WHERE rowid = ?2 AND snapshot = ?3",
                            vec![
                                Value::Text(rewrite.shared.clone()),
                                Value::Integer(rewrite.rowid),
                                Value::Text(rewrite.read.clone()),
                            ],
                        )
                        .await?;
                    if changed == 1 {
                        written += 1;
                        before += rewrite.read.len() as u64;
                        after += rewrite.shared.len() as u64;
                    } else {
                        contended += 1;
                    }
                }
                conn.execute(
                    "UPDATE skill_prompt_sharing_state
                        SET cursor_rowid = ?1, rewritten = rewritten + ?2 WHERE id = 1",
                    vec![Value::Integer(cursor), Value::Integer(written as i64)],
                )
                .await?;
                Ok::<_, DbError>((written, contended, before, after))
            })
        })
        .await?;
    page.rewritten = written;
    page.contended = contended;
    page.bytes_before = before;
    page.bytes_after = after_bytes;
    page.write = writing.elapsed();
    Ok((page, cursor))
}

#[cfg(test)]
#[path = "skill_prompts_tests.rs"]
mod tests;
