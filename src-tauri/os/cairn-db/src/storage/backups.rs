use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::Value;

pub const RUN_RETENTION_MS: i64 = 90 * 24 * 60 * 60 * 1000;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupRun {
    pub id: i64,
    pub destination: String,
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
     lock_held_ms, pruned, destination";

fn run_from(row: &crate::turso::Row) -> DbResult<BackupRun> {
    let stream = row.text(1)?;
    let outcome = row.text(6)?;
    Ok(BackupRun {
        id: row.i64(0)?,
        destination: row.text(15)?,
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

pub async fn fork_instance(db: &LocalDb, now_ms: i64) -> DbResult<String> {
    let fresh = uuid::Uuid::new_v4().to_string();
    let id = fresh.clone();
    db.write(move |conn| {
        let id = id.clone();
        Box::pin(async move { set_instance_id_conn(conn, &id, now_ms).await })
    })
    .await?;
    Ok(fresh)
}

pub async fn set_instance_id_conn(
    conn: &TrackedConnection,
    instance_id: &str,
    now_ms: i64,
) -> DbResult<()> {
    conn.execute("DELETE FROM backup_instance", ()).await?;
    conn.execute(
        "INSERT INTO backup_instance (singleton, instance_id, created_at) VALUES (1, ?1, ?2)",
        (instance_id.to_string(), now_ms),
    )
    .await?;
    Ok(())
}

pub async fn start_run(
    db: &LocalDb,
    destination: &str,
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
        Value::Text(destination.into()),
    ];
    db.write(move |conn| {
        let params = params.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "INSERT INTO backup_runs \
                     (stream, subject, trigger, started_at, outcome, destination) \
                     VALUES (?1, ?2, ?3, ?4, 'running', ?5) RETURNING id",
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

pub async fn interrupt_running(db: &LocalDb, now_ms: i64) -> DbResult<u64> {
    db.execute(
        "UPDATE backup_runs SET outcome = 'interrupted', finished_at = ?1, \
         detail = coalesce(detail, 'the process stopped during the pass') \
         WHERE outcome = 'running'",
        (now_ms,),
    )
    .await
}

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

pub async fn recent_runs(
    db: &LocalDb,
    destination: Option<&str>,
    limit: i64,
) -> DbResult<Vec<BackupRun>> {
    match destination {
        Some(destination) => {
            db.query_all(
                format!(
                    "SELECT {COLUMNS} FROM backup_runs WHERE destination = ?1 \
                     ORDER BY id DESC LIMIT ?2"
                ),
                (destination.to_string(), limit),
                run_from,
            )
            .await
        }
        None => {
            db.query_all(
                format!("SELECT {COLUMNS} FROM backup_runs ORDER BY id DESC LIMIT ?1"),
                (limit,),
                run_from,
            )
            .await
        }
    }
}

pub async fn latest_run(
    db: &LocalDb,
    destination: &str,
    stream: BackupStream,
    subject: &str,
    outcomes: &[BackupOutcome],
) -> DbResult<Option<BackupRun>> {
    let wanted: Vec<&str> = outcomes.iter().map(|outcome| outcome.as_str()).collect();
    let placeholders = (0..wanted.len())
        .map(|n| format!("?{}", n + 4))
        .collect::<Vec<_>>()
        .join(", ");
    let mut params = vec![
        Value::Text(destination.into()),
        Value::Text(stream.as_str().into()),
        Value::Text(subject.into()),
    ];
    params.extend(wanted.iter().map(|outcome| Value::Text((*outcome).into())));
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM backup_runs WHERE destination = ?1 AND stream = ?2 \
             AND subject = ?3 AND outcome IN ({placeholders}) \
             ORDER BY started_at DESC, id DESC LIMIT 1"
        ),
        params,
        run_from,
    )
    .await
}

pub async fn failures_since(
    db: &LocalDb,
    destination: &str,
    stream: BackupStream,
    subject: &str,
    since_ms: i64,
) -> DbResult<u32> {
    let count = db
        .query_one(
            "SELECT count(*) FROM backup_runs WHERE destination = ?1 AND stream = ?2 \
             AND subject = ?3 AND outcome IN ('failed', 'interrupted') AND started_at > ?4",
            (
                destination.to_string(),
                stream.as_str().to_string(),
                subject.to_string(),
                since_ms,
            ),
            |row| row.i64(0),
        )
        .await?;
    Ok(count.max(0) as u32)
}

pub async fn subjects(db: &LocalDb) -> DbResult<Vec<(String, BackupStream, String)>> {
    let rows = db
        .query_all(
            "SELECT DISTINCT destination, stream, subject FROM backup_runs \
             ORDER BY destination, stream, subject",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(destination, stream, subject)| {
            BackupStream::parse(&stream).map(|s| (destination, s, subject))
        })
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
            "default",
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
        let stuck = start_run(
            &db,
            "nas",
            BackupStream::Db,
            "cairn.db",
            BackupTrigger::Manual,
            30,
        )
        .await
        .unwrap();

        let latest_ok = latest_run(
            &db,
            "default",
            BackupStream::Db,
            "cairn.db",
            &[BackupOutcome::Ok],
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(latest_ok.id, ok);
        assert_eq!(latest_ok.destination, "default");
        assert!(latest_run(
            &db,
            "nas",
            BackupStream::Db,
            "cairn.db",
            &[BackupOutcome::Ok]
        )
        .await
        .unwrap()
        .is_none());
        assert_eq!(latest_ok.generation.as_deref(), Some("g1"));
        assert_eq!(latest_ok.finished_at, Some(20));

        assert_eq!(interrupt_running(&db, 40).await.unwrap(), 1);
        let stuck = get_run(&db, stuck).await.unwrap().unwrap();
        assert_eq!(stuck.outcome, BackupOutcome::Interrupted);
        assert_eq!(
            failures_since(&db, "nas", BackupStream::Db, "cairn.db", 0)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            failures_since(&db, "default", BackupStream::Db, "cairn.db", 0)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            subjects(&db).await.unwrap(),
            vec![
                (
                    "default".to_string(),
                    BackupStream::Db,
                    "cairn.db".to_string()
                ),
                ("nas".to_string(), BackupStream::Db, "cairn.db".to_string()),
            ]
        );
        assert_eq!(prune_runs(&db, 40 + RUN_RETENTION_MS).await.unwrap(), 2);

        let forked = fork_instance(&db, 50).await.unwrap();
        assert_ne!(forked, id);
        assert_eq!(instance_id(&db, 60).await.unwrap(), forked);
    }
}
