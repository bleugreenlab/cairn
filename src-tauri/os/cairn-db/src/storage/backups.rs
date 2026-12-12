//! The backup scheduler's records: this instance's stable id and one row per
//! backup pass (`backup_runs`). Timestamps are epoch milliseconds.

use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::Value;

/// How long finished pass rows are kept.
pub const RUN_RETENTION_MS: i64 = 90 * 24 * 60 * 60 * 1000;

/// What a pass backs up.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum BackupStream {
    Db,
    Jj,
    Secrets,
}

impl BackupStream {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Db => "db",
            Self::Jj => "jj",
            Self::Secrets => "secrets",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        [Self::Db, Self::Jj, Self::Secrets]
            .into_iter()
            .find(|stream| stream.as_str() == text)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupTrigger {
    Schedule,
    Manual,
}

impl BackupTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Schedule => "schedule",
            Self::Manual => "manual",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupOutcome {
    Running,
    Ok,
    Skipped,
    Failed,
    Interrupted,
}

impl BackupOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Ok => "ok",
            Self::Skipped => "skipped",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        [
            Self::Running,
            Self::Ok,
            Self::Skipped,
            Self::Failed,
            Self::Interrupted,
        ]
        .into_iter()
        .find(|outcome| outcome.as_str() == text)
    }
}

/// One pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupRun {
    pub id: i64,
    pub stream: BackupStream,
    pub subject: String,
    pub trigger: String,
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub outcome: BackupOutcome,
    pub detail: Option<String>,
    pub snapshot_id: Option<String>,
    pub generation: Option<String>,
    pub uncompressed_bytes: Option<i64>,
    pub compressed_bytes: Option<i64>,
    pub uploaded_bytes: Option<i64>,
    pub lock_held_ms: Option<i64>,
    pub pruned: Option<i64>,
}

/// How a pass ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunFinish {
    pub outcome: BackupOutcome,
    pub detail: Option<String>,
    pub snapshot_id: Option<String>,
    pub generation: Option<String>,
    pub uncompressed_bytes: Option<i64>,
    pub compressed_bytes: Option<i64>,
    pub uploaded_bytes: Option<i64>,
    pub lock_held_ms: Option<i64>,
    pub pruned: Option<i64>,
}

impl RunFinish {
    pub fn new(outcome: BackupOutcome) -> Self {
        Self {
            outcome,
            detail: None,
            snapshot_id: None,
            generation: None,
            uncompressed_bytes: None,
            compressed_bytes: None,
            uploaded_bytes: None,
            lock_held_ms: None,
            pruned: None,
        }
    }
}

const COLUMNS: &str = "id, stream, subject, trigger, started_at, finished_at, outcome, detail, \
     snapshot_id, generation, uncompressed_bytes, compressed_bytes, uploaded_bytes, \
     lock_held_ms, pruned";

fn run_from(row: &crate::turso::Row) -> DbResult<BackupRun> {
    let stream = row.text(1)?;
    let outcome = row.text(6)?;
    Ok(BackupRun {
        id: row.i64(0)?,
        stream: BackupStream::parse(&stream)
            .ok_or_else(|| DbError::internal(format!("unknown backup stream {stream}")))?,
        subject: row.text(2)?,
        trigger: row.text(3)?,
        started_at: row.i64(4)?,
        finished_at: row.opt_i64(5)?,
        outcome: BackupOutcome::parse(&outcome)
            .ok_or_else(|| DbError::internal(format!("unknown backup outcome {outcome}")))?,
        detail: row.opt_text(7)?,
        snapshot_id: row.opt_text(8)?,
        generation: row.opt_text(9)?,
        uncompressed_bytes: row.opt_i64(10)?,
        compressed_bytes: row.opt_i64(11)?,
        uploaded_bytes: row.opt_i64(12)?,
        lock_held_ms: row.opt_i64(13)?,
        pruned: row.opt_i64(14)?,
    })
}

/// This instance's backup id, minted on first call. The singleton's primary
/// key makes the mint safe against a racing first call: both insert-or-ignore
/// the same row, and both read the winner.
pub async fn instance_id(db: &LocalDb, now_ms: i64) -> DbResult<String> {
    let candidate = uuid::Uuid::new_v4().to_string();
    db.execute(
        "INSERT OR IGNORE INTO backup_instance (singleton, instance_id, created_at) \
         VALUES (1, ?1, ?2)",
        (candidate.as_str(), now_ms),
    )
    .await?;
    db.query_one(
        "SELECT instance_id FROM backup_instance WHERE singleton = 1",
        (),
        |row| row.text(0),
    )
    .await
}

/// Give a restored copy a new instance id, so it backs up under its own
/// namespace beside the original instead of into it.
pub async fn fork_instance(db: &LocalDb, now_ms: i64) -> DbResult<String> {
    let fresh = uuid::Uuid::new_v4().to_string();
    db.execute("DELETE FROM backup_instance", ()).await?;
    db.execute(
        "INSERT INTO backup_instance (singleton, instance_id, created_at) VALUES (1, ?1, ?2)",
        (fresh.as_str(), now_ms),
    )
    .await?;
    Ok(fresh)
}

pub async fn start_run(
    db: &LocalDb,
    stream: BackupStream,
    subject: &str,
    trigger: BackupTrigger,
    now_ms: i64,
) -> DbResult<i64> {
    let params = vec![
        Value::Text(stream.as_str().into()),
        Value::Text(subject.into()),
        Value::Text(trigger.as_str().into()),
        Value::Integer(now_ms),
    ];
    db.write(move |conn| {
        let params = params.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "INSERT INTO backup_runs (stream, subject, trigger, started_at, outcome) \
                     VALUES (?1, ?2, ?3, ?4, 'running') RETURNING id",
                    params,
                )
                .await?;
            let row = rows
                .next()
                .await?
                .ok_or_else(|| DbError::internal("INSERT ... RETURNING id returned no row"))?;
            row.i64(0)
        })
    })
    .await
}

fn opt_text(value: &Option<String>) -> Value {
    value.clone().map_or(Value::Null, Value::Text)
}

fn opt_int(value: Option<i64>) -> Value {
    value.map_or(Value::Null, Value::Integer)
}

pub async fn finish_run(db: &LocalDb, id: i64, finish: &RunFinish, now_ms: i64) -> DbResult<()> {
    let params = vec![
        Value::Integer(now_ms),
        Value::Text(finish.outcome.as_str().into()),
        opt_text(&finish.detail),
        opt_text(&finish.snapshot_id),
        opt_text(&finish.generation),
        opt_int(finish.uncompressed_bytes),
        opt_int(finish.compressed_bytes),
        opt_int(finish.uploaded_bytes),
        opt_int(finish.lock_held_ms),
        opt_int(finish.pruned),
        Value::Integer(id),
    ];
    db.execute(
        "UPDATE backup_runs SET finished_at = ?1, outcome = ?2, detail = ?3, snapshot_id = ?4, \
         generation = ?5, uncompressed_bytes = ?6, compressed_bytes = ?7, uploaded_bytes = ?8, \
         lock_held_ms = ?9, pruned = ?10 WHERE id = ?11",
        params,
    )
    .await?;
    Ok(())
}

/// Mark every pass still `running` as `interrupted`: at boot, none can be.
pub async fn interrupt_running(db: &LocalDb, now_ms: i64) -> DbResult<u64> {
    db.execute(
        "UPDATE backup_runs SET outcome = 'interrupted', finished_at = ?1, \
         detail = coalesce(detail, 'the process stopped during the pass') \
         WHERE outcome = 'running'",
        (now_ms,),
    )
    .await
}

/// Delete finished passes older than [`RUN_RETENTION_MS`].
pub async fn prune_runs(db: &LocalDb, now_ms: i64) -> DbResult<u64> {
    db.execute(
        "DELETE FROM backup_runs WHERE outcome != 'running' AND started_at < ?1",
        (now_ms - RUN_RETENTION_MS,),
    )
    .await
}

pub async fn get_run(db: &LocalDb, id: i64) -> DbResult<Option<BackupRun>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM backup_runs WHERE id = ?1"),
        (id,),
        run_from,
    )
    .await
}

/// The newest passes, newest first.
pub async fn recent_runs(db: &LocalDb, limit: i64) -> DbResult<Vec<BackupRun>> {
    db.query_all(
        format!("SELECT {COLUMNS} FROM backup_runs ORDER BY id DESC LIMIT ?1"),
        (limit,),
        run_from,
    )
    .await
}

/// The newest pass of `stream` on `subject` whose outcome is one of
/// `outcomes`.
pub async fn latest_run(
    db: &LocalDb,
    stream: BackupStream,
    subject: &str,
    outcomes: &[BackupOutcome],
) -> DbResult<Option<BackupRun>> {
    let wanted: Vec<&str> = outcomes.iter().map(|outcome| outcome.as_str()).collect();
    let placeholders = (0..wanted.len())
        .map(|n| format!("?{}", n + 3))
        .collect::<Vec<_>>()
        .join(", ");
    let mut params = vec![
        Value::Text(stream.as_str().into()),
        Value::Text(subject.into()),
    ];
    params.extend(wanted.iter().map(|outcome| Value::Text((*outcome).into())));
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM backup_runs WHERE stream = ?1 AND subject = ?2 \
             AND outcome IN ({placeholders}) ORDER BY started_at DESC, id DESC LIMIT 1"
        ),
        params,
        run_from,
    )
    .await
}

/// How many failed or interrupted passes of `stream` on `subject` started
/// after `since_ms`.
pub async fn failures_since(
    db: &LocalDb,
    stream: BackupStream,
    subject: &str,
    since_ms: i64,
) -> DbResult<u32> {
    let count = db
        .query_one(
            "SELECT count(*) FROM backup_runs WHERE stream = ?1 AND subject = ?2 \
             AND outcome IN ('failed', 'interrupted') AND started_at > ?3",
            (stream.as_str().to_string(), subject.to_string(), since_ms),
            |row| row.i64(0),
        )
        .await?;
    Ok(count.max(0) as u32)
}

/// Every `(stream, subject)` that has a pass.
pub async fn subjects(db: &LocalDb) -> DbResult<Vec<(BackupStream, String)>> {
    let rows = db
        .query_all(
            "SELECT DISTINCT stream, subject FROM backup_runs ORDER BY stream, subject",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(stream, subject)| BackupStream::parse(&stream).map(|s| (s, subject)))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::migrated_test_db;

    #[tokio::test]
    async fn runs_record_finish_and_recover_at_boot() {
        let db = migrated_test_db("backups").await;
        let id = instance_id(&db, 1).await.unwrap();
        assert_eq!(instance_id(&db, 2).await.unwrap(), id, "minted once");

        let ok = start_run(
            &db,
            BackupStream::Db,
            "cairn.db",
            BackupTrigger::Schedule,
            10,
        )
        .await
        .unwrap();
        let mut finish = RunFinish::new(BackupOutcome::Ok);
        finish.snapshot_id = Some("20261211T070509Z-0a1b2c".into());
        finish.generation = Some("g1".into());
        finish.lock_held_ms = Some(3);
        finish_run(&db, ok, &finish, 20).await.unwrap();
        let stuck = start_run(&db, BackupStream::Db, "cairn.db", BackupTrigger::Manual, 30)
            .await
            .unwrap();

        let latest_ok = latest_run(&db, BackupStream::Db, "cairn.db", &[BackupOutcome::Ok])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest_ok.id, ok);
        assert_eq!(latest_ok.generation.as_deref(), Some("g1"));
        assert_eq!(latest_ok.finished_at, Some(20));

        assert_eq!(interrupt_running(&db, 40).await.unwrap(), 1);
        let stuck = get_run(&db, stuck).await.unwrap().unwrap();
        assert_eq!(stuck.outcome, BackupOutcome::Interrupted);
        assert_eq!(
            subjects(&db).await.unwrap(),
            vec![(BackupStream::Db, "cairn.db".to_string())]
        );
        assert_eq!(prune_runs(&db, 40 + RUN_RETENTION_MS).await.unwrap(), 2);

        let forked = fork_instance(&db, 50).await.unwrap();
        assert_ne!(forked, id);
        assert_eq!(instance_id(&db, 60).await.unwrap(), forked);
    }
}
