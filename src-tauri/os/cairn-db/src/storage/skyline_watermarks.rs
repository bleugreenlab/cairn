use super::{DbResult, RowExt, TrackedConnection};

async fn warn_if_count_too_low(
    conn: &TrackedConnection,
    stored_count_sql: &str,
    counter: &str,
    owner_id: &str,
    count_delta: i64,
) -> DbResult<()> {
    if count_delta >= 0 {
        return Ok(());
    }
    let mut rows = conn.query(stored_count_sql, [owner_id]).await?;
    let stored = match rows.next().await? {
        Some(row) => row.i64(0)?,
        None => 0,
    };
    drop(rows);
    if stored.saturating_add(count_delta) < 0 {
        log::warn!(
            "skyline {counter} count for {owner_id} was too low: stored {stored}, changing by {count_delta}; floored at 0"
        );
    }
    Ok(())
}

pub async fn record_event_change(
    conn: &TrackedConnection,
    session_id: &str,
    count_delta: i64,
    reset: bool,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO session_skyline_watermarks (session_id) VALUES (?1)
         ON CONFLICT(session_id) DO NOTHING",
        [session_id],
    )
    .await?;
    warn_if_count_too_low(
        conn,
        "SELECT event_count FROM session_skyline_watermarks WHERE session_id = ?1",
        "session event",
        session_id,
        count_delta,
    )
    .await?;
    // WHY: a drifted count only degrades a cache hint, so it must not fail the event deletion
    // it shares a transaction with.
    conn.execute(
        "UPDATE session_skyline_watermarks SET
            event_count = MAX(0, event_count + ?2),
            event_revision = event_revision + 1,
            event_reset_revision = CASE WHEN ?3 = 1 THEN event_revision + 1 ELSE event_reset_revision END
         WHERE session_id = ?1",
        turso::params![session_id, count_delta, i64::from(reset)],
    ).await?;
    Ok(())
}

pub async fn record_job_event_change(
    conn: &TrackedConnection,
    job_id: &str,
    count_delta: i64,
) -> DbResult<()> {
    warn_if_count_too_low(
        conn,
        "SELECT event_count FROM job_skyline_watermarks WHERE job_id = ?1",
        "job event",
        job_id,
        count_delta,
    )
    .await?;
    conn.execute(
        "UPDATE job_skyline_watermarks
         SET event_count = MAX(0, event_count + ?2), event_revision = event_revision + 1,
             event_reset_revision = event_revision + 1
         WHERE job_id = ?1",
        turso::params![job_id, count_delta],
    )
    .await?;
    Ok(())
}

pub async fn retire_job_skyline_watermarks(
    conn: &TrackedConnection,
    jobs: &str,
    owner_id: &str,
) -> DbResult<()> {
    conn.execute(
        &format!(
            "UPDATE job_skyline_watermarks
             SET event_count = 0, event_revision = event_revision + 1,
                 event_reset_revision = event_revision + 1, edge_run_seq = 0, edge_sequence = 0
             WHERE job_id IN ({jobs})"
        ),
        [owner_id],
    )
    .await?;
    Ok(())
}

pub async fn record_event_insert(conn: &TrackedConnection, event_id: &str) -> DbResult<()> {
    conn.execute(
        "INSERT INTO job_skyline_watermarks
            (job_id, event_count, event_revision, edge_run_seq, edge_sequence)
         SELECT r.job_id, 1, 1, r.run_seq, e.sequence
         FROM events e JOIN runs r ON r.id = e.run_id
         WHERE e.id = ?1 AND r.job_id IS NOT NULL
         ON CONFLICT(job_id) DO UPDATE SET
            event_count = event_count + 1,
            event_revision = event_revision + 1,
            event_reset_revision = CASE
                WHEN (excluded.edge_run_seq, excluded.edge_sequence) <= (edge_run_seq, edge_sequence)
                THEN event_revision + 1 ELSE event_reset_revision END,
            edge_run_seq = MAX(edge_run_seq, excluded.edge_run_seq),
            edge_sequence = CASE
                WHEN excluded.edge_run_seq > edge_run_seq THEN excluded.edge_sequence
                WHEN excluded.edge_run_seq = edge_run_seq THEN MAX(edge_sequence, excluded.edge_sequence)
                ELSE edge_sequence END",
        [event_id],
    )
    .await?;
    record_session_event_insert(conn, event_id).await
}

async fn record_session_event_insert(conn: &TrackedConnection, event_id: &str) -> DbResult<()> {
    let mut rows = conn.query(
        "SELECT e.session_id, r.session_id, CASE WHEN r.session_id = e.session_id THEN 0 ELSE 1 END,
                CASE WHEN r.session_id = e.session_id THEN r.created_at ELSE 0 END,
                CASE WHEN r.session_id = e.session_id THEN r.rowid ELSE 0 END, e.sequence, e.rowid
         FROM events e LEFT JOIN runs r ON r.id = e.run_id WHERE e.id = ?1",
        [event_id],
    ).await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let Some(session_id) = row.opt_text(0)? else {
        return Ok(());
    };
    let run_session = row.opt_text(1)?;
    let edge = [
        row.i64(2)?,
        row.i64(3)?,
        row.i64(4)?,
        row.i64(5)?,
        row.i64(6)?,
    ];
    drop(rows);
    let mut rows = conn
        .query(
            "SELECT edge_present, edge_run_unknown, edge_run_created_at, edge_run_rowid,
                edge_sequence, edge_event_rowid
         FROM session_skyline_watermarks WHERE session_id = ?1",
            [session_id.as_str()],
        )
        .await?;
    let previous = match rows.next().await? {
        Some(row) if row.i64(0)? != 0 => Some([
            row.i64(1)?,
            row.i64(2)?,
            row.i64(3)?,
            row.i64(4)?,
            row.i64(5)?,
        ]),
        _ => None,
    };
    drop(rows);
    let cross_session = run_session
        .as_deref()
        .is_some_and(|run_session| run_session != session_id);
    let reset = cross_session || previous.is_some_and(|previous| edge <= previous);
    record_event_change(conn, &session_id, 1, reset).await?;
    if previous.is_none_or(|previous| edge > previous) {
        conn.execute(
            "UPDATE session_skyline_watermarks SET edge_present = 1,
                edge_run_unknown = ?2, edge_run_created_at = ?3, edge_run_rowid = ?4,
                edge_sequence = ?5, edge_event_rowid = ?6 WHERE session_id = ?1",
            turso::params![session_id, edge[0], edge[1], edge[2], edge[3], edge[4]],
        )
        .await?;
    }
    Ok(())
}

pub async fn record_job_vibe_change(conn: &TrackedConnection, event_id: &str) -> DbResult<()> {
    conn.execute(
        "INSERT INTO job_skyline_watermarks (job_id, vibe_revision)
         SELECT r.job_id, 1 FROM events e JOIN runs r ON r.id = e.run_id
         WHERE e.id = ?1 AND r.job_id IS NOT NULL
         ON CONFLICT(job_id) DO UPDATE SET vibe_revision = vibe_revision + 1",
        [event_id],
    )
    .await?;
    conn.execute(
        "INSERT INTO job_skyline_vibe_mutations (job_id, event_id, revision, css_color)
         SELECT r.job_id, e.id, w.vibe_revision, v.css_color
         FROM events e JOIN runs r ON r.id = e.run_id
         JOIN job_skyline_watermarks w ON w.job_id = r.job_id
         LEFT JOIN event_vibes v ON v.event_id = e.id WHERE e.id = ?1
         ON CONFLICT(job_id, event_id) DO UPDATE SET
             revision = excluded.revision, css_color = excluded.css_color",
        [event_id],
    )
    .await?;
    Ok(())
}

pub async fn record_vibe_change(
    conn: &TrackedConnection,
    session_id: &str,
    event_id: &str,
    count_delta: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO session_skyline_watermarks (session_id) VALUES (?1)
         ON CONFLICT(session_id) DO NOTHING",
        [session_id],
    )
    .await?;
    warn_if_count_too_low(
        conn,
        "SELECT vibe_count FROM session_skyline_watermarks WHERE session_id = ?1",
        "session vibe",
        session_id,
        count_delta,
    )
    .await?;
    conn.execute(
        "UPDATE session_skyline_watermarks SET
            vibe_count = MAX(0, vibe_count + ?2),
            vibe_revision = vibe_revision + 1 WHERE session_id = ?1",
        turso::params![session_id, count_delta],
    )
    .await?;
    conn.execute(
        "INSERT INTO skyline_vibe_mutations (session_id, event_id, revision)
         SELECT session_id, ?2, vibe_revision FROM session_skyline_watermarks WHERE session_id = ?1
         ON CONFLICT(session_id, event_id) DO UPDATE SET revision = excluded.revision",
        turso::params![session_id, event_id],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct EventMutationSnapshot {
    pub event_id: String,
    pub session_id: Option<String>,
    pub vibe_session_id: Option<String>,
    pub job_id: Option<String>,
}

pub async fn snapshot_event(
    conn: &TrackedConnection,
    event_id: &str,
) -> DbResult<Option<EventMutationSnapshot>> {
    let mut rows = conn
        .query(
            "SELECT e.session_id, v.session_id, r.job_id FROM events e
         LEFT JOIN event_vibes v ON v.event_id = e.id
         LEFT JOIN runs r ON r.id = e.run_id WHERE e.id = ?1",
            [event_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            Ok(EventMutationSnapshot {
                event_id: event_id.to_owned(),
                session_id: row.opt_text(0)?,
                vibe_session_id: row.opt_text(1)?,
                job_id: row.opt_text(2)?,
            })
        })
        .transpose()
}

pub async fn record_event_delete(
    conn: &TrackedConnection,
    previous: &EventMutationSnapshot,
) -> DbResult<()> {
    if let Some(job) = previous.job_id.as_deref() {
        record_job_event_change(conn, job, -1).await?;
    }
    if let Some(session) = previous.session_id.as_deref() {
        record_event_change(conn, session, -1, true).await?;
    }
    if let Some(session) = previous.vibe_session_id.as_deref() {
        record_vibe_change(conn, session, &previous.event_id, -1).await?;
    }
    Ok(())
}

pub async fn record_event_rewrite(
    conn: &TrackedConnection,
    event_id: &str,
    previous_session_id: Option<&str>,
) -> DbResult<()> {
    if let Some(session) = previous_session_id {
        record_event_change(conn, session, -1, true).await?;
    }
    record_event_data_change(conn, event_id, false).await?;
    record_session_event_insert(conn, event_id).await
}

pub async fn record_event_data_change(
    conn: &TrackedConnection,
    event_id: &str,
    notify_session: bool,
) -> DbResult<()> {
    if let Some(snapshot) = snapshot_event(conn, event_id).await? {
        if let Some(job) = snapshot.job_id.as_deref() {
            record_job_event_change(conn, job, 0).await?;
        }
        if notify_session {
            if let Some(session) = snapshot.session_id.as_deref() {
                record_event_change(conn, session, 0, true).await?;
            }
        }
    }
    Ok(())
}

pub async fn delete_vibe(conn: &TrackedConnection, event_id: &str) -> DbResult<u64> {
    let mut rows = conn
        .query(
            "SELECT session_id FROM event_vibes WHERE event_id = ?1",
            [event_id],
        )
        .await?;
    let session = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => return Ok(0),
    };
    drop(rows);
    let deleted = conn
        .execute("DELETE FROM event_vibes WHERE event_id = ?1", [event_id])
        .await?;
    if deleted > 0 {
        record_job_vibe_change(conn, event_id).await?;
        if let Some(session) = session {
            record_vibe_change(conn, &session, event_id, -1).await?;
        }
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{DbError, LocalDb, MigrationRunner, TURSO_MIGRATIONS};

    #[tokio::test]
    async fn job_color_journal_distinguishes_an_eviction_from_a_deletion() {
        let (_temp, db) = fixture().await;
        db.execute_script(
            "INSERT INTO jobs VALUES ('job');
             UPDATE runs SET job_id = 'job', run_seq = 1 WHERE id = 'r';",
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                record_job_vibe_change(conn, "e").await?;
                conn.execute("DELETE FROM event_vibes WHERE event_id = 'e'", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let journal = || {
            db.query_one(
                "SELECT revision, css_color FROM job_skyline_vibe_mutations
                 WHERE job_id = 'job' AND event_id = 'e'",
                (),
                |row| Ok((row.i64(0)?, row.opt_text(1)?)),
            )
        };
        assert_eq!(journal().await.unwrap(), (1, Some("red".to_string())));
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO event_vibes VALUES('e',501,'a','red')", ())
                    .await?;
                delete_vibe(conn, "e").await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(journal().await.unwrap(), (2, None));
    }

    #[tokio::test]
    async fn a_count_lower_than_its_decrement_floors_at_zero_and_still_moves_the_revision() {
        let (_temp, db) = fixture().await;
        db.execute(
            "INSERT INTO job_skyline_watermarks(job_id, event_count, event_revision) VALUES('job',1,1)",
            (),
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                record_job_event_change(conn, "job", -2).await?;
                record_event_change(conn, "a", -2, true).await?;
                record_vibe_change(conn, "a", "e", -2).await
            })
        })
        .await
        .unwrap();
        assert_eq!(snapshot(&db, "a").await, [0, 2, 2, 0, 2]);
        let job = db
            .query_one(
                "SELECT event_count, event_revision, event_reset_revision
                 FROM job_skyline_watermarks WHERE job_id = 'job'",
                (),
                |row| Ok((row.i64(0)?, row.i64(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(job, (0, 2, 2));
    }

    async fn fixture() -> (tempfile::TempDir, LocalDb) {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open(temp.path().join("skyline-hints.db"))
            .await
            .unwrap();
        db.execute_batch(
            "CREATE TABLE sessions(id TEXT PRIMARY KEY);
             CREATE TABLE runs(id TEXT PRIMARY KEY, session_id TEXT, created_at INTEGER, job_id TEXT, run_seq INTEGER);
             CREATE TABLE jobs(id TEXT PRIMARY KEY);
             CREATE TABLE history_tier_runs(run_id TEXT, scope_id TEXT, event_rows INTEGER);
             CREATE TABLE history_tier(scope_id TEXT, evicted_at INTEGER);
             CREATE TABLE events(id TEXT PRIMARY KEY, session_id TEXT, run_id TEXT, sequence INTEGER);
             CREATE TABLE event_vibes(event_id TEXT PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE, revision INTEGER, session_id TEXT, css_color TEXT);
             CREATE TABLE session_skyline_cache(session_id TEXT, latest_event_created_at INTEGER);
             INSERT INTO sessions VALUES('a'),('b');
             INSERT INTO runs VALUES('r','a',10,NULL,NULL),('other','b',20,NULL,NULL);
             INSERT INTO events VALUES('e','a','r',1);
             INSERT INTO event_vibes VALUES('e',500,'a','red');
             INSERT INTO session_skyline_cache VALUES('a',123);"
        ).await.unwrap();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "session_skyline_watermarks")
            .unwrap();
        let job_migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == "job_skyline_watermarks")
            .unwrap();
        MigrationRunner::new(vec![migration, job_migration])
            .run(&db)
            .await
            .unwrap();
        (temp, db)
    }

    async fn snapshot(db: &LocalDb, session: &str) -> Vec<i64> {
        db.query_all(
            "SELECT event_count,event_revision,event_reset_revision,vibe_count,vibe_revision
             FROM session_skyline_watermarks WHERE session_id=?1",
            [session.to_owned()],
            |row| (0..5).map(|i| row.i64(i)).collect::<Result<Vec<_>, _>>(),
        )
        .await
        .unwrap()
        .remove(0)
    }

    #[tokio::test]
    async fn application_hints_follow_actual_mutations_in_their_transaction() {
        let (_temp, db) = fixture().await;
        assert_eq!(snapshot(&db, "a").await, [1, 1, 1, 1, 1]);
        assert_eq!(
            db.query_all("SELECT COUNT(*) FROM session_skyline_cache", (), |row| row
                .i64(0))
                .await
                .unwrap(),
            [0]
        );
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO events VALUES('tail','a','r',2)", ())
                    .await?;
                record_event_insert(conn, "tail").await
            })
        })
        .await
        .unwrap();
        let tail = snapshot(&db, "a").await;
        assert_eq!(tail, [2, 2, 1, 1, 1]);
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("UPDATE events SET sequence=10 WHERE id='e'", ())
                    .await?;
                record_event_rewrite(conn, "e", Some("a")).await?;
                conn.execute("INSERT INTO events VALUES('middle','a','r',3)", ())
                    .await?;
                record_event_insert(conn, "middle").await?;
                conn.execute(
                    "UPDATE event_vibes SET revision=revision WHERE event_id='e'",
                    (),
                )
                .await?;
                record_vibe_change(conn, "a", "e", 0).await
            })
        })
        .await
        .unwrap();
        let rewritten = snapshot(&db, "a").await;
        assert_eq!(rewritten[0], 3);
        assert_eq!(rewritten[1], rewritten[2]);
        assert_eq!((rewritten[3], rewritten[4]), (1, 2));
        db.write(|conn| {
            Box::pin(async move {
                let previous = snapshot_event(conn, "e").await?.unwrap();
                conn.execute(
                    "UPDATE events SET session_id='b',run_id='other' WHERE id='e'",
                    (),
                )
                .await?;
                record_event_rewrite(conn, "e", previous.session_id.as_deref()).await?;
                let previous = snapshot_event(conn, "e").await?.unwrap();
                conn.execute("DELETE FROM events WHERE id='e'", ()).await?;
                record_event_delete(conn, &previous).await
            })
        })
        .await
        .unwrap();
        assert_eq!(snapshot(&db, "a").await[0], 2);
        assert_eq!(snapshot(&db, "a").await[3], 0);
        assert_eq!(snapshot(&db, "b").await[0], 0);
        let journal = db
            .query_all(
                "SELECT revision FROM skyline_vibe_mutations WHERE session_id='a' AND event_id='e'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(journal, [3]);
        let before = snapshot(&db, "a").await;
        let result: DbResult<()> = db
            .write(|conn| {
                Box::pin(async move {
                    conn.execute("INSERT INTO events VALUES('rollback','a','r',11)", ())
                        .await?;
                    record_event_insert(conn, "rollback").await?;
                    Err(DbError::Internal("abort probe".into()))
                })
            })
            .await;
        assert!(result.is_err());
        assert_eq!(snapshot(&db, "a").await, before);
        db.write(|conn| {
            Box::pin(async move {
                record_event_change(conn, "a", -2, true).await?;
                conn.execute("DELETE FROM events WHERE session_id='a'", ())
                    .await?;
                conn.execute("DELETE FROM sessions WHERE id='a'", ())
                    .await?;
                conn.execute("INSERT INTO sessions VALUES('a')", ()).await?;
                conn.execute("INSERT INTO events VALUES('again','a','r',0)", ())
                    .await?;
                record_event_insert(conn, "again").await
            })
        })
        .await
        .unwrap();
        let reinserted = snapshot(&db, "a").await;
        assert_eq!(reinserted[0], 1);
        assert!(reinserted[1] > before[1]);
        assert!(reinserted[2] > before[2]);
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO event_vibes VALUES('again',501,'b','blue')", ())
                    .await?;
                record_vibe_change(conn, "b", "again", 1).await?;
                assert_eq!(delete_vibe(conn, "again").await?, 1);
                assert_eq!(delete_vibe(conn, "again").await?, 0);
                Ok(())
            })
        })
        .await
        .unwrap();
        let vibe_deleted = snapshot(&db, "b").await;
        assert_eq!((vibe_deleted[3], vibe_deleted[4]), (0, 3));
        db.execute_batch("UPDATE session_skyline_watermarks SET event_revision=9007199254740991 WHERE session_id='a';
                          UPDATE session_skyline_watermarks SET vibe_revision=9007199254740991 WHERE session_id='b';")
            .await.unwrap();
        assert!(db
            .write(|conn| Box::pin(async move { record_event_change(conn, "a", 0, true).await }))
            .await
            .is_err());
        assert!(db
            .write(|conn| Box::pin(async move { record_vibe_change(conn, "b", "again", 0).await }))
            .await
            .is_err());
        assert_eq!(snapshot(&db, "a").await[1], 9_007_199_254_740_991);
        assert_eq!(snapshot(&db, "b").await[4], 9_007_199_254_740_991);
    }
}
