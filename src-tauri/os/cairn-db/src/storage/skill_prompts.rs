use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};

use cairn_domain::{ExecutionSnapshot, SkillPrompt, SKILL_PROMPT_KEY, SKILL_PROMPT_SHA256_KEY};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};

use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::Value;

pub const PAGE_ROWS: usize = 8;
pub const PAGE_BYTES: usize = 1024 * 1024;

pub fn prompt_sha256(prompt: &str) -> String {
    super::history_pack::hex(&Sha256::digest(prompt.as_bytes()))
}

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

pub async fn sharing_state(db: &LocalDb) -> DbResult<(i64, bool)> {
    db.query_one(
        "SELECT cursor_rowid, completed_at IS NOT NULL FROM skill_prompt_sharing_state WHERE id = 1",
        (),
        |row| Ok((row.i64(0)?, row.i64(1)? != 0)),
    )
    .await
}

pub async fn complete_sharing(db: &LocalDb) -> DbResult<()> {
    db.execute(
        "UPDATE skill_prompt_sharing_state SET completed_at = unixepoch() WHERE id = 1",
        (),
    )
    .await
    .map(|_| ())
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SharingPage {
    pub rows_read: usize,
    pub rewritten: usize,
    pub contended: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub done: bool,
    pub read: Duration,
    pub write: Duration,
}

struct Rewrite {
    rowid: i64,
    read: String,
    shared: String,
}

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
