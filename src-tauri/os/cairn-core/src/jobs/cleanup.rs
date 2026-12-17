//! Canonical teardown for the graph rooted at jobs owned by one entity.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::storage::{DbError, DbResult, RowExt};
use cairn_db::storage::skyline_watermarks::{
    record_event_change, record_vibe_change, snapshot_event,
};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Value};

#[derive(Debug, Clone, Copy)]
pub(crate) enum JobOwner {
    Issue,
    Thread,
    /// One execution's jobs, which leave when a queued execution that never
    /// launched is held again.
    Execution,
}

impl JobOwner {
    fn column(self) -> &'static str {
        match self {
            Self::Issue => "issue_id",
            Self::Thread => "thread_id",
            Self::Execution => "execution_id",
        }
    }

    fn runs(self, jobs: &str) -> String {
        match self {
            // Historical issue runs may predate jobs or otherwise have no job_id.
            Self::Issue => format!("SELECT id FROM runs WHERE issue_id = ?1 OR job_id IN ({jobs})"),
            Self::Thread | Self::Execution => {
                format!("SELECT id FROM runs WHERE job_id IN ({jobs})")
            }
        }
    }

    /// Every run the owner's deletion removes, including runs the caller's final
    /// parent delete reaches only by foreign-key cascade. An issue delete cascades
    /// to its executions and on to their jobs and runs, and an event that leaves
    /// that way would bypass the skyline counters.
    fn removed_runs(self, runs: &str) -> String {
        match self {
            Self::Issue => format!(
                "{runs} OR job_id IN (SELECT id FROM jobs WHERE execution_id IN
                     (SELECT id FROM executions WHERE issue_id = ?1))"
            ),
            Self::Thread | Self::Execution => runs.to_string(),
        }
    }
}

/// Delete the events matching `events_where` and record each actual removal in
/// the skyline counters of the same transaction.
///
/// Ownership is captured by primary key before the delete because the vibe rows
/// leave by cascade. The delete must remove exactly the captured rows; any
/// mismatch, or a counter write failure, fails the caller's transaction.
pub(crate) async fn delete_counted_events(
    conn: &TrackedConnection,
    events_where: &str,
    params: Vec<Value>,
) -> DbResult<u64> {
    let mut ids = Vec::new();
    let mut rows = conn
        .query(
            &format!("SELECT id FROM events WHERE {events_where}"),
            params.clone(),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        ids.push(row.text(0)?);
    }
    drop(rows);
    let mut removed_events = BTreeMap::<String, i64>::new();
    let mut removed_vibes = Vec::new();
    for id in &ids {
        let _ = cairn_db::stored_status::threads::thread_event_deleting(conn, id).await?;
        let Some(snapshot) = snapshot_event(conn, id).await? else {
            continue;
        };
        if let Some(session) = snapshot.session_id {
            *removed_events.entry(session).or_default() += 1;
        }
        if let Some(session) = snapshot.vibe_session_id {
            removed_vibes.push((session, snapshot.event_id));
        }
    }
    let deleted = conn
        .execute(&format!("DELETE FROM events WHERE {events_where}"), params)
        .await?;
    if deleted != ids.len() as u64 {
        return Err(DbError::Internal(format!(
            "counted event delete removed {deleted} rows but captured {}",
            ids.len()
        )));
    }
    for (session, count) in removed_events {
        record_event_change(conn, &session, -count, true).await?;
    }
    for (session, event_id) in removed_vibes {
        record_vibe_change(conn, &session, &event_id, -1).await?;
    }
    Ok(deleted)
}

/// Delete the vibes matching `vibes_where`, journalling each actual removal so
/// readers can clear a color whose vibe no longer exists.
pub(crate) async fn delete_counted_vibes(
    conn: &TrackedConnection,
    vibes_where: &str,
    params: Vec<Value>,
) -> DbResult<u64> {
    let mut captured = Vec::new();
    let mut rows = conn
        .query(
            &format!("SELECT event_id, session_id FROM event_vibes WHERE {vibes_where}"),
            params.clone(),
        )
        .await?;
    while let Some(row) = rows.next().await? {
        captured.push((row.text(0)?, row.opt_text(1)?));
    }
    drop(rows);
    let deleted = conn
        .execute(
            &format!("DELETE FROM event_vibes WHERE {vibes_where}"),
            params,
        )
        .await?;
    if deleted != captured.len() as u64 {
        return Err(DbError::Internal(format!(
            "counted vibe delete removed {deleted} rows but captured {}",
            captured.len()
        )));
    }
    for (event_id, session) in captured {
        if let Some(session) = session {
            record_vibe_change(conn, &session, &event_id, -1).await?;
        }
    }
    Ok(deleted)
}

/// Release the history catalog of the runs `removed_runs` selects (bound to
/// `?1`, the owner id), before any of them is deleted.
///
/// An archived run's events are no longer hot, so no delete trigger queues
/// their search deletes. Instead each job with an archived run gets one
/// job-scoped search delete, which removes every event document of the job:
/// the whole job leaves with its owner, and naming the events one by one would
/// mean fetching packs inside this write.
///
/// A catalog scope whose mapped runs all leave is dropped with its run and
/// session mappings. Its pack object stays for the content store's collector.
/// A scope that keeps other runs keeps its catalog rows.
async fn forget_archived_history(
    conn: &TrackedConnection,
    removed_runs: &str,
    owner_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'history_tier'",
            (),
        )
        .await?;
    let has_catalog = rows.next().await?.is_some();
    drop(rows);
    if !has_catalog {
        return Ok(());
    }

    let mut rows = conn
        .query(
            &format!("SELECT id, job_id FROM runs WHERE id IN ({removed_runs})"),
            params![owner_id],
        )
        .await?;
    let mut removed = Vec::new();
    while let Some(row) = rows.next().await? {
        removed.push((row.text(0)?, row.opt_text(1)?));
    }
    drop(rows);

    let mut scopes = BTreeSet::new();
    let mut archived_jobs = BTreeSet::new();
    for (run_id, job_id) in &removed {
        let mut rows = conn
            .query(
                "SELECT m.scope_id, h.evicted_at FROM history_tier_runs m
                 JOIN history_tier h ON h.scope_id = m.scope_id
                 WHERE m.run_id = ?1",
                params![run_id.as_str()],
            )
            .await?;
        if let Some(row) = rows.next().await? {
            scopes.insert(row.text(0)?);
            if row.opt_i64(1)?.is_some() {
                archived_jobs.extend(job_id.clone());
            }
        }
    }

    for job_id in archived_jobs {
        conn.execute(
            "INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status,
                                       created_at)
             VALUES (lower(hex(randomblob(16))), ?1, ?2, 'event', 'delete', 'pending',
                     unixepoch())",
            params![cairn_db::storage::JOB_EVENTS_OUTBOX_TABLE, job_id.as_str()],
        )
        .await?;
    }

    let removed: HashSet<&str> = removed.iter().map(|(run, _)| run.as_str()).collect();
    for scope_id in scopes {
        let mut rows = conn
            .query(
                "SELECT run_id FROM history_tier_runs WHERE scope_id = ?1",
                params![scope_id.as_str()],
            )
            .await?;
        let mut whole = true;
        while let Some(row) = rows.next().await? {
            whole &= removed.contains(row.text(0)?.as_str());
        }
        drop(rows);
        if !whole {
            continue;
        }
        for table in ["history_tier_runs", "history_tier_sessions", "history_tier"] {
            conn.execute(
                &format!("DELETE FROM {table} WHERE scope_id = ?1"),
                params![scope_id.as_str()],
            )
            .await?;
        }
    }
    Ok(())
}

/// Delete every job selected by one owner and the non-cascading graph beneath it.
///
/// The owner column comes from a closed enum, never user input. Pointer cycles are
/// broken before leaves are removed in immediate-foreign-key order.
pub(crate) async fn delete_owned_jobs(
    conn: &TrackedConnection,
    owner: JobOwner,
    owner_id: &str,
) -> DbResult<()> {
    let column = owner.column();
    let jobs = format!("SELECT id FROM jobs WHERE {column} = ?1");
    let runs = owner.runs(&jobs);

    // Once the jobs are gone the capture locator must still be able to finish
    // its file-first cleanup, even if the file's build volume is detached.
    conn.execute(
        format!(
            "UPDATE execution_outputs SET delete_requested_at = COALESCE(delete_requested_at, unixepoch())
              WHERE job_id IN ({jobs})"
        ),
        params![owner_id],
    )
    .await?;
    let mut rows = conn.query(&jobs, params![owner_id]).await?;
    let mut job_ids = Vec::new();
    while let Some(row) = rows.next().await? {
        job_ids.push(row.text(0)?);
    }
    drop(rows);
    for job_id in &job_ids {
        let _ = cairn_db::stored_status::notifications::job_deleted(conn, job_id).await?;
    }
    conn.execute(
        &format!(
            "UPDATE jobs SET current_session_id = NULL, current_turn_id = NULL,
             resume_session_id = NULL WHERE {column} = ?1"
        ),
        params![owner_id],
    )
    .await?;
    conn.execute(
        &format!(
            "UPDATE turns SET predecessor_id = NULL
             WHERE job_id IN ({jobs}) OR run_id IN ({runs})"
        ),
        params![owner_id],
    )
    .await?;
    conn.execute(
        &format!(
            "UPDATE sessions SET replaced_by_id = NULL, parent_session_id = NULL
             WHERE job_id IN ({jobs})"
        ),
        params![owner_id],
    )
    .await?;
    conn.execute(
        &format!("UPDATE artifacts SET parent_version_id = NULL WHERE job_id IN ({jobs})"),
        params![owner_id],
    )
    .await?;

    conn.execute(
        &format!("DELETE FROM provider_limit_holds WHERE job_id IN ({jobs}) OR run_id IN ({runs})"),
        params![owner_id],
    )
    .await?;

    forget_archived_history(conn, &owner.removed_runs(&runs), owner_id).await?;
    delete_counted_events(
        conn,
        &format!("run_id IN ({})", owner.removed_runs(&runs)),
        vec![Value::Text(owner_id.to_string())],
    )
    .await?;
    for table in ["prompts", "permission_requests"] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE run_id IN ({runs})"),
            params![owner_id],
        )
        .await?;
    }
    conn.execute(
        &format!("DELETE FROM turns WHERE job_id IN ({jobs}) OR run_id IN ({runs})"),
        params![owner_id],
    )
    .await?;
    conn.execute(
        &format!("DELETE FROM sessions WHERE job_id IN ({jobs})"),
        params![owner_id],
    )
    .await?;
    conn.execute(
        &format!("DELETE FROM execution_trigger_sources WHERE source_job_id IN ({jobs})"),
        params![owner_id],
    )
    .await?;
    conn.execute(
        &format!("DELETE FROM merge_requests WHERE job_id IN ({jobs})"),
        params![owner_id],
    )
    .await?;
    conn.execute(
        &format!("DELETE FROM runs WHERE id IN ({runs})"),
        params![owner_id],
    )
    .await?;
    for table in [
        "thread_compaction_entries",
        "thread_compactions",
        "thread_compaction_marks",
        "thread_eras",
        "thread_era_children",
    ] {
        conn.execute(
            &format!("DELETE FROM {table} WHERE job_id IN ({jobs})"),
            params![owner_id],
        )
        .await?;
    }
    conn.execute(
        &format!("DELETE FROM jobs WHERE {column} = ?1"),
        params![owner_id],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::SearchFilters;
    use crate::storage::{LocalDb, SearchIndex};
    use cairn_db::storage::history_pack::testing::{
        archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
    };

    async fn count(db: &LocalDb, sql: &str) -> i64 {
        db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
    }

    fn event_hits(index: &SearchIndex, query: &str) -> Vec<String> {
        let filters = SearchFilters {
            content_types: Some(vec!["event".to_string()]),
            ..Default::default()
        };
        index
            .search(query, Some(filters))
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect()
    }

    #[tokio::test]
    async fn deleting_an_owner_of_archived_runs_drops_their_documents_and_catalog() {
        let db_dir = tempfile::tempdir().unwrap();
        let index_dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(db_dir.path().join("cleanup.db"))
            .await
            .unwrap();
        let events = seed_fixture_execution(&db, "cleanup-archived").await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        archive_for_test(&db).await;
        assert_eq!(count(&db, "SELECT COUNT(*) FROM events").await, 0);
        let index = SearchIndex::open_or_create(index_dir.path()).unwrap();
        index.rebuild(&db).await.unwrap();
        assert_eq!(event_hits(&index, "task"), vec![events.plain.clone()]);

        db.write(|conn| {
            Box::pin(async move { delete_owned_jobs(conn, JobOwner::Issue, "issue-1").await })
        })
        .await
        .unwrap();

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM search_outbox WHERE source_table = 'jobs'
                   AND source_id = 'job-1' AND op = 'delete' AND status = 'pending'"
            )
            .await,
            1
        );
        for table in ["history_tier", "history_tier_runs", "history_tier_sessions"] {
            assert_eq!(
                count(&db, &format!("SELECT COUNT(*) FROM {table}")).await,
                0,
                "{table}"
            );
        }
        index.apply_pending(&db).await.unwrap();
        assert!(event_hits(&index, "task").is_empty());
        assert!(event_hits(&index, "second").is_empty());
    }
}
