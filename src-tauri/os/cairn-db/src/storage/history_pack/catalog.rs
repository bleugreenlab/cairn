use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use turso::Value;

use super::write::BuiltPack;
use super::{HistoryPack, PackError, ScopeKind};
use crate::storage::content_store::content_hash;
use crate::storage::{ContentStore, DbResult, LocalDb, RowExt};

const MAPPING_ROWS_PER_WRITE: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TierScope {
    pub kind: ScopeKind,
    pub id: String,
    pub owner_id: String,
    pub through_generation: Option<i64>,
}

impl TierScope {
    pub fn execution(execution_id: &str) -> TierScope {
        TierScope {
            kind: ScopeKind::Execution,
            id: execution_id.to_string(),
            owner_id: execution_id.to_string(),
            through_generation: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TierEntry {
    pub scope_id: String,
    pub kind: ScopeKind,
    pub owner_id: String,
    pub content_hash: String,
    pub format: i64,
    pub bytes: i64,
    pub hot_bytes_estimate: i64,
    pub row_counts: BTreeMap<String, u64>,
    pub resolved_at: i64,
    pub packed_at: i64,
    pub evicted_at: Option<i64>,
    pub through_generation: Option<i64>,
    pub reconstruction_degraded: Option<i64>,
    pub reconstruction_unverified: Option<i64>,
    pub reconstruction_legacy: Option<i64>,
}

impl TierEntry {
    pub fn eviction_hold(&self) -> Option<String> {
        match self.reconstruction_unverified {
            None => Some("reconstruction not recorded (packed before disclosure)".to_string()),
            Some(unverified) if unverified > 0 => Some(format!(
                "{unverified} reconstructions do not match their recorded sha"
            )),
            Some(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishFacts {
    pub hot_bytes_estimate: i64,
    pub resolved_at: i64,
    pub packed_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Published {
    pub catalog_writes: Vec<Duration>,
}

#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    #[error("{kind} {scope_id} has already been evicted; its history pack cannot be replaced")]
    Evicted { kind: ScopeKind, scope_id: String },
    #[error("{kind} {scope_id} covers a {what} already mapped to another catalogued scope")]
    Claimed {
        kind: ScopeKind,
        scope_id: String,
        what: &'static str,
    },
    #[error("this database has no archive store")]
    NoStore,
    #[error("the store did not return the object it just took")]
    ReadBackMissing,
    #[error("the stored pack does not match what was written: {0}")]
    Mismatch(String),
    #[error(transparent)]
    Pack(#[from] PackError),
    #[error(transparent)]
    Db(#[from] crate::storage::DbError),
}

pub async fn publish(
    db: &LocalDb,
    built: &BuiltPack,
    facts: PublishFacts,
) -> Result<Published, PublishError> {
    let store = db.content_store().ok_or(PublishError::NoStore)?;
    publish_to(db, store.as_ref(), built, facts).await
}

pub async fn publish_to(
    db: &LocalDb,
    store: &dyn ContentStore,
    built: &BuiltPack,
    facts: PublishFacts,
) -> Result<Published, PublishError> {
    let scope = &built.scope;
    if tier_entry(db, &scope.id)
        .await?
        .is_some_and(|entry| entry.evicted_at.is_some())
    {
        return Err(evicted(scope));
    }
    store
        .put(&built.content_hash, &built.bytes)
        .await
        .map_err(PackError::from)?;
    let stored = store
        .get(&built.content_hash)
        .await
        .map_err(PackError::from)?
        .ok_or(PublishError::ReadBackMissing)?;
    let (expected_hash, expected_manifest) = (built.content_hash.clone(), built.manifest.clone());
    tokio::task::spawn_blocking(move || verify_stored(stored, &expected_hash, &expected_manifest))
        .await
        .map_err(|error| {
            PublishError::Mismatch(format!("the verification task failed: {error}"))
        })??;
    let catalog_writes = record(db, built, facts).await?;
    Ok(Published { catalog_writes })
}

fn evicted(scope: &TierScope) -> PublishError {
    PublishError::Evicted {
        kind: scope.kind,
        scope_id: scope.id.clone(),
    }
}

fn verify_stored(
    stored: Vec<u8>,
    expected_hash: &str,
    expected_manifest: &super::Manifest,
) -> Result<(), PublishError> {
    let _region = cairn_platform::runtime_regions::enter("archival/pack");
    let stored_hash = content_hash(&stored);
    if stored_hash != expected_hash {
        return Err(PublishError::Mismatch(format!(
            "the stored content hash {stored_hash} differs from the built one {expected_hash}"
        )));
    }
    let pack = HistoryPack::open(stored)?;
    pack.verify()
        .map_err(|error| PublishError::Mismatch(error.to_string()))?;
    if pack.manifest() != expected_manifest {
        return Err(PublishError::Mismatch(
            "the stored manifest differs from the built one".to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn mapping_sql(table: &str, key: &str, count: usize) -> String {
    let placeholders = (0..count)
        .map(|index| format!("(?{})", index + 2))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT OR REPLACE INTO {table}({key}, scope_id)
         SELECT column1, ?1 FROM (VALUES {placeholders})
         WHERE NOT EXISTS (
             SELECT 1 FROM history_tier WHERE scope_id = ?1 AND evicted_at IS NOT NULL
         )
         AND NOT EXISTS (
             SELECT 1 FROM (VALUES {placeholders}) wanted
             JOIN {table} held ON held.{key} = wanted.column1
             JOIN history_tier owner ON owner.scope_id = held.scope_id
             WHERE held.scope_id <> ?1
         )"
    )
}

enum MappingRefused {
    Evicted,
    Claimed,
}

async fn map_to_scope(
    db: &LocalDb,
    table: &str,
    key: &str,
    scope_id: &str,
    ids: &[String],
) -> DbResult<Result<Vec<Duration>, MappingRefused>> {
    let mut writes = Vec::new();
    for chunk in ids.chunks(MAPPING_ROWS_PER_WRITE) {
        let mut binds = vec![Value::Text(scope_id.to_string())];
        binds.extend(chunk.iter().cloned().map(Value::Text));
        let started = Instant::now();
        let changed = db
            .execute(mapping_sql(table, key, chunk.len()), binds)
            .await?;
        writes.push(started.elapsed());
        if changed < chunk.len() as u64 {
            let evicted = tier_entry(db, scope_id)
                .await?
                .is_some_and(|entry| entry.evicted_at.is_some());
            return Ok(Err(if evicted {
                MappingRefused::Evicted
            } else {
                MappingRefused::Claimed
            }));
        }
    }
    Ok(Ok(writes))
}

async fn record(
    db: &LocalDb,
    built: &BuiltPack,
    facts: PublishFacts,
) -> Result<Vec<Duration>, PublishError> {
    let scope = &built.scope;
    let run_ids: Vec<String> = built
        .manifest
        .runs
        .iter()
        .map(|run| run.id.clone())
        .collect();
    let session_ids: Vec<String> = built
        .manifest
        .sessions
        .iter()
        .filter(|session| session.job_id.is_some())
        .map(|session| session.id.clone())
        .collect();
    let mut writes = Vec::new();
    for (table, key, what, ids) in [
        ("history_tier_runs", "run_id", "run", &run_ids),
        (
            "history_tier_sessions",
            "session_id",
            "session",
            &session_ids,
        ),
    ] {
        match map_to_scope(db, table, key, &scope.id, ids).await? {
            Ok(timed) => writes.extend(timed),
            Err(MappingRefused::Evicted) => return Err(evicted(scope)),
            Err(MappingRefused::Claimed) => {
                return Err(PublishError::Claimed {
                    kind: scope.kind,
                    scope_id: scope.id.clone(),
                    what,
                })
            }
        }
    }
    let row_counts = serde_json::to_string(&built.stats.rows)
        .map_err(|error| crate::storage::DbError::internal(error.to_string()))?;
    let tally = &built.stats.reconstruction;
    let count = |n: u64| Value::Integer(i64::try_from(n).unwrap_or(i64::MAX));
    let started = Instant::now();
    let changed = db
        .execute(
            "INSERT INTO history_tier
            (scope_id, kind, owner_id, content_hash, format, bytes, hot_bytes_estimate,
             row_counts, resolved_at, packed_at, evicted_at, through_generation,
             reconstruction_degraded, reconstruction_unverified, reconstruction_legacy)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL, ?11, ?12, ?13, ?14)
         ON CONFLICT(scope_id) DO UPDATE SET
             content_hash = excluded.content_hash,
             format = excluded.format,
             bytes = excluded.bytes,
             hot_bytes_estimate = excluded.hot_bytes_estimate,
             row_counts = excluded.row_counts,
             resolved_at = excluded.resolved_at,
             packed_at = excluded.packed_at,
             through_generation = excluded.through_generation,
             reconstruction_degraded = excluded.reconstruction_degraded,
             reconstruction_unverified = excluded.reconstruction_unverified,
             reconstruction_legacy = excluded.reconstruction_legacy
         WHERE history_tier.evicted_at IS NULL",
            vec![
                Value::Text(scope.id.clone()),
                Value::Text(scope.kind.as_str().to_string()),
                Value::Text(scope.owner_id.clone()),
                Value::Text(built.content_hash.clone()),
                Value::Integer(i64::from(built.manifest.format)),
                Value::Integer(built.bytes.len() as i64),
                Value::Integer(facts.hot_bytes_estimate),
                Value::Text(row_counts),
                Value::Integer(facts.resolved_at),
                Value::Integer(facts.packed_at),
                scope.through_generation.map_or(Value::Null, Value::Integer),
                count(tally.unresolved()),
                count(tally.unverified),
                count(tally.restored_legacy),
            ],
        )
        .await?;
    writes.push(started.elapsed());
    if changed == 0 {
        return Err(evicted(scope));
    }
    Ok(writes)
}

pub async fn invalidate_for_event(db: &LocalDb, event_id: &str) -> DbResult<Option<String>> {
    if !db.has_history_catalog() {
        return Ok(None);
    }
    let Some(scope_id) = db
        .query_opt(
            "SELECT m.scope_id FROM events e
             JOIN history_tier_runs m ON m.run_id = e.run_id
             WHERE e.id = ?1",
            (event_id.to_string(),),
            |row| row.text(0),
        )
        .await?
    else {
        return Ok(None);
    };
    let id = scope_id.clone();
    let dropped = db
        .write(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let dropped = conn
                    .execute(
                        "DELETE FROM history_tier WHERE scope_id = ?1 AND evicted_at IS NULL",
                        (id.as_str(),),
                    )
                    .await?;
                for table in ["history_tier_runs", "history_tier_sessions"] {
                    conn.execute(
                        &format!(
                            "DELETE FROM {table} WHERE scope_id = ?1
                             AND NOT EXISTS (SELECT 1 FROM history_tier WHERE scope_id = ?1)"
                        ),
                        (id.as_str(),),
                    )
                    .await?;
                }
                Ok(dropped)
            })
        })
        .await?;
    Ok((dropped > 0).then_some(scope_id))
}

pub async fn tier_entry(db: &LocalDb, scope_id: &str) -> DbResult<Option<TierEntry>> {
    db.query_opt(
        "SELECT scope_id, kind, owner_id, content_hash, format, bytes, hot_bytes_estimate,
                row_counts, resolved_at, packed_at, evicted_at, through_generation,
                reconstruction_degraded, reconstruction_unverified, reconstruction_legacy
         FROM history_tier WHERE scope_id = ?1",
        (scope_id.to_string(),),
        |row| {
            let kind = row.text(1)?;
            Ok(TierEntry {
                scope_id: row.text(0)?,
                kind: ScopeKind::parse(&kind).ok_or_else(|| {
                    crate::storage::DbError::internal(format!(
                        "history_tier names an unknown scope kind {kind:?}"
                    ))
                })?,
                owner_id: row.text(2)?,
                content_hash: row.text(3)?,
                format: row.i64(4)?,
                bytes: row.i64(5)?,
                hot_bytes_estimate: row.i64(6)?,
                row_counts: serde_json::from_str(&row.text(7)?).unwrap_or_default(),
                resolved_at: row.i64(8)?,
                packed_at: row.i64(9)?,
                evicted_at: row.opt_i64(10)?,
                through_generation: row.opt_i64(11)?,
                reconstruction_degraded: row.opt_i64(12)?,
                reconstruction_unverified: row.opt_i64(13)?,
                reconstruction_legacy: row.opt_i64(14)?,
            })
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(unverified: Option<i64>) -> TierEntry {
        TierEntry {
            scope_id: "exec".into(),
            kind: ScopeKind::Execution,
            owner_id: "exec".into(),
            content_hash: "hash".into(),
            format: 1,
            bytes: 1,
            hot_bytes_estimate: 1,
            row_counts: BTreeMap::new(),
            resolved_at: 1,
            packed_at: 1,
            evicted_at: None,
            through_generation: None,
            reconstruction_degraded: unverified.map(|_| 4),
            reconstruction_unverified: unverified,
            reconstruction_legacy: unverified.map(|_| 9),
        }
    }

    #[test]
    fn eviction_holds_a_pack_that_is_unknown_or_unverified() {
        assert_eq!(
            entry(None).eviction_hold().as_deref(),
            Some("reconstruction not recorded (packed before disclosure)")
        );
        assert_eq!(
            entry(Some(3)).eviction_hold().as_deref(),
            Some("3 reconstructions do not match their recorded sha")
        );
        assert_eq!(entry(Some(0)).eviction_hold(), None);
    }
}
