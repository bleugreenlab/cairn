//! Private-store obligations. Call membership hooks in the same transaction as
//! run_queue; execution insertion may have committed in a different database.
use super::projection::Owner;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;

pub(super) const CLAIM_SQL: &str = "UPDATE queue_placement_jobs SET state='leased', lease_owner=?2,\n                 lease_generation=lease_generation+1,lease_expires_at=?3,\n                 started_at=COALESCE(started_at,?4),\n                 last_rescore_started_at=CASE WHEN kind='rescore' AND started_at IS NULL THEN ?4 ELSE last_rescore_started_at END,\n                 updated_at=?4\n                 WHERE id=?1 AND ((state='pending' AND next_attempt_at<=?4) OR\n                    (state='leased' AND lease_expires_at<=?4))";

pub async fn join_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    issue_id: &str,
    owner: &Owner,
    now: i64,
    new_entry: bool,
    inherited_from: Option<&str>,
) -> DbResult<()> {
    let owner_key = owner.key();
    let mut rows = conn
        .query(
            "SELECT membership_id,owner_key,rank FROM run_queue WHERE execution_id=?1",
            params![execution_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let old = row.text(0)?;
    let old_owner = row.text(1)?;
    // The one-based stored rank, the same quantity demand and endorsement
    // receipts call `from_rank`/`to_rank`.
    let rank = row.i64(2)?;
    drop(rows);
    let joining = old.is_empty();
    let membership_id = if joining {
        uuid::Uuid::new_v4().to_string()
    } else {
        old
    };
    conn.execute(
        "UPDATE run_queue SET membership_id=?2, project_id=?3, owner_key=?4, version=version+1
         WHERE execution_id=?1 AND (membership_id='' OR project_id<>?3 OR owner_key<>?4)",
        params![
            execution_id,
            membership_id.as_str(),
            owner.project_id.as_str(),
            owner_key.as_str()
        ],
    )
    .await?;
    if !old_owner.is_empty() && old_owner != owner_key {
        conn.execute(
            "UPDATE queue_placement_jobs SET project_id=?3,owner_key=?4,
             generation=generation+1,state='pending',lease_owner=NULL,lease_expires_at=NULL,
             progress='{}',next_attempt_at=?5,updated_at=?5
             WHERE kind='insertion' AND execution_id=?1 AND membership_id=?2 AND state IN ('pending','leased')",
            params![
                execution_id,
                membership_id.as_str(),
                owner.project_id.as_str(),
                owner_key.as_str(),
                now
            ],
        )
        .await?;
        // An explicit placement stays protected when its issue is reparented.
        conn.execute(
            "UPDATE queue_position_locks SET project_id=?3,owner_key=?4
             WHERE execution_id=?1 AND membership_id=?2",
            params![
                execution_id,
                membership_id.as_str(),
                owner.project_id.as_str(),
                owner_key.as_str()
            ],
        )
        .await?;
    }
    // Existing rows receive identity metadata at upgrade, not new ranking work.
    if !joining || !new_entry {
        return Ok(());
    }
    let job_id = format!("insertion:{execution_id}:{membership_id}");
    if let Some(sibling) = inherited_from {
        // Forecast accounting needs a durable carrier, but inherited positions
        // must never become pending ranking work.
        conn.execute(
            "INSERT INTO queue_placement_jobs
             (id,project_id,owner_key,kind,state,execution_id,membership_id,completed_at,created_at,updated_at,payload)
             VALUES(?1,?2,?3,'insertion','completed',?4,?5,?6,?6,?6,?7)",
            params![job_id.as_str(),owner.project_id.as_str(),owner_key.as_str(),execution_id,
                membership_id.as_str(),now,serde_json::json!({"cause":"inherited","issue_id":issue_id,"inherited_from":sibling}).to_string()],
        ).await?;
        conn.execute(
            "INSERT INTO queue_position_locks
             (execution_id,membership_id,project_id,owner_key,actor_json,created_at,payload)
             SELECT ?1,?2,?3,?4,l.actor_json,?5,json_object('inherited_from',q.execution_id,'inherited_membership',q.membership_id)
             FROM run_queue q JOIN queue_position_locks l
               ON l.execution_id=q.execution_id AND l.membership_id=q.membership_id
             WHERE q.execution_id=?6 AND q.issue_id=?7",
            params![execution_id,membership_id.as_str(),owner.project_id.as_str(),owner_key.as_str(),now,sibling,issue_id],
        ).await?;
        conn.execute(
            "INSERT INTO queue_overrides
             (id,project_id,owner_key,execution_id,membership_id,actor_json,operation,protection_before,protection_after,created_at,payload)
             SELECT ?1,project_id,owner_key,execution_id,membership_id,actor_json,'inherited',0,1,?2,payload
             FROM queue_position_locks WHERE execution_id=?3 AND membership_id=?4",
            params![format!("inherit:{execution_id}:{membership_id}"),now,execution_id,membership_id.as_str()],
        ).await?;
        let receipt_id = format!("inherited:{job_id}");
        conn.execute(
            "INSERT INTO queue_placements
             (id,project_id,owner_key,execution_id,membership_id,job_id,status,reason,application_key,applied_at,created_at,payload)
             VALUES(?1,?2,?3,?4,?5,?6,'applied','Inherited the existing issue position',?1,?7,?7,?8)",
            params![receipt_id.as_str(),owner.project_id.as_str(),owner_key.as_str(),execution_id,
                membership_id.as_str(),job_id.as_str(),now,
                serde_json::json!({"cause":"inherited","inherited_from":sibling,"ranking_pending":false,"rank":rank}).to_string()],
        ).await?;
        return Ok(());
    }
    conn.execute(
        "INSERT OR IGNORE INTO queue_placement_jobs
         (id,project_id,owner_key,kind,execution_id,membership_id,next_attempt_at,created_at,updated_at,payload)
         VALUES(?1,?2,?3,'insertion',?4,?5,?6,?6,?6,?7)",
        params![job_id.as_str(),owner.project_id.as_str(),owner_key.as_str(),execution_id,
            membership_id.as_str(),now,serde_json::json!({"cause":"first_membership","issue_id":issue_id}).to_string()],
    ).await?;
    conn.execute(
        "INSERT OR IGNORE INTO queue_placements
         (id,project_id,owner_key,execution_id,membership_id,job_id,created_at,payload)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            format!("provisional:{job_id}"),
            owner.project_id.as_str(),
            owner_key.as_str(),
            execution_id,
            membership_id.as_str(),
            job_id.as_str(),
            now,
            serde_json::json!({"cause":"first_membership","ranking_pending":true,"rank":rank})
                .to_string()
        ],
    )
    .await?;
    Ok(())
}

/// Reopen the existing membership obligation without changing queue order.
/// Call in the queue transaction after checking the current movable projection.
pub async fn request_reinsertion(
    conn: &TrackedConnection,
    execution_id: &str,
    membership_id: &str,
    cause: &str,
) -> DbResult<()> {
    let now = chrono::Utc::now().timestamp();
    let mut rows = conn
        .query(
            "UPDATE queue_placement_jobs SET generation=generation+1,state='pending',
         project_id=(SELECT q.project_id FROM run_queue q WHERE q.execution_id=?1 AND q.membership_id=?2),
         owner_key=(SELECT q.owner_key FROM run_queue q WHERE q.execution_id=?1 AND q.membership_id=?2),
         lease_owner=NULL,lease_expires_at=NULL,progress='{}',started_at=NULL,completed_at=NULL,
         operational_payload_pruned_at=NULL,next_attempt_at=?3,updated_at=?3,
         payload=json_set(payload,'$.cause',?4)
         WHERE kind='insertion' AND execution_id=?1 AND membership_id=?2
         AND EXISTS(SELECT 1 FROM run_queue q WHERE q.execution_id=?1 AND q.membership_id=?2)
         RETURNING id,project_id,owner_key,generation",
            params![execution_id, membership_id, now, cause],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let (job, project, owner, generation) = (row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?);
    drop(rows);
    conn.execute(
        "INSERT INTO queue_placements
         (id,project_id,owner_key,execution_id,membership_id,job_id,generation,created_at,payload)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![
            format!("provisional:{job}:{generation}"),
            project,
            owner,
            execution_id,
            membership_id,
            job,
            generation,
            now,
            serde_json::json!({"cause":cause,"ranking_pending":true}).to_string()
        ],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct Lease {
    pub id: String,
    pub owner_key: String,
    pub project_id: String,
    pub kind: String,
    pub execution_id: Option<String>,
    pub membership_id: Option<String>,
    pub generation: i64,
    pub lease_generation: i64,
    pub holder: String,
    pub progress: String,
}

/// Pending and expired work use separate covering seeks, not an OR scan.
pub async fn due(db: &LocalDb, now: i64, limit: i64) -> DbResult<Vec<String>> {
    db.read(move |conn| Box::pin(async move {
        let mut ids = Vec::new();
        for sql in [
            "SELECT id FROM queue_placement_jobs WHERE state='pending' AND next_attempt_at<=?1 ORDER BY next_attempt_at,id LIMIT ?2",
            "SELECT id FROM queue_placement_jobs WHERE state='leased' AND lease_expires_at<=?1 ORDER BY lease_expires_at,id LIMIT ?2",
        ] {
            let mut rows = conn.query(sql, params![now,limit]).await?;
            while let Some(row) = rows.next().await? { ids.push(row.text(0)?); }
        }
        ids.truncate(limit as usize);
        Ok(ids)
    })).await
}

pub async fn claim(
    db: &LocalDb,
    id: &str,
    now: i64,
    lease_seconds: i64,
) -> DbResult<Option<Lease>> {
    let id = id.to_owned();
    let holder = uuid::Uuid::new_v4().to_string();
    db.write(move |conn| {
        let (id,holder) = (id.clone(),holder.clone());
        Box::pin(async move {
            let changed = conn.execute(
                CLAIM_SQL,
                params![id.as_str(),holder.as_str(),now+lease_seconds,now],
            ).await?;
            if changed == 0 { return Ok(None); }
            let mut rows = conn.query(
                "SELECT owner_key,project_id,kind,execution_id,membership_id,generation,lease_generation,progress
                 FROM queue_placement_jobs WHERE id=?1 AND lease_owner=?2",
                params![id.as_str(),holder.as_str()],
            ).await?;
            let Some(row) = rows.next().await? else { return Ok(None); };
            Ok(Some(Lease { id,holder,owner_key:row.text(0)?,project_id:row.text(1)?,
                kind:row.text(2)?,execution_id:row.opt_text(3)?,membership_id:row.opt_text(4)?,
                generation:row.i64(5)?,lease_generation:row.i64(6)?,progress:row.text(7)? }))
        })
    }).await
}

pub async fn release(
    db: &LocalDb,
    lease: &Lease,
    now: i64,
    delay: i64,
    progress: &str,
) -> DbResult<()> {
    let (lease, progress) = (lease.clone(), progress.to_owned());
    db.write(move |conn| {
        let (lease,progress)=(lease.clone(),progress.clone());
        Box::pin(async move {
            conn.execute(
                "UPDATE queue_placement_jobs SET state='pending',lease_owner=NULL,lease_expires_at=NULL,
                 next_attempt_at=?4,progress=?5,updated_at=?6
                 WHERE id=?1 AND lease_owner=?2 AND lease_generation=?3 AND generation=?7",
                params![lease.id.as_str(),lease.holder.as_str(),lease.lease_generation,
                    now+delay,progress.as_str(),now,lease.generation],
            ).await?;
            Ok(())
        })
    }).await
}

/// One durable row per owner carries both throttle state and the newest desired
/// version. Invalidating a lease never resets the last actual rescore start.
pub async fn request_rescore(db: &LocalDb, owner: &Owner, context: &str, now: i64) -> DbResult<()> {
    let (owner, context) = (owner.clone(), context.to_owned());
    db.write(move |conn| {
        let (owner,context)=(owner.clone(),context.clone());
        Box::pin(async move {
            let key=owner.key();
            conn.execute(
                "INSERT INTO queue_placement_jobs
                 (id,project_id,owner_key,kind,context_version,next_attempt_at,created_at,updated_at)
                 VALUES(?1,?2,?3,'rescore',?4,?5,?5,?5)
                 ON CONFLICT(id) DO UPDATE SET context_version=?4,generation=generation+1,operational_payload_pruned_at=NULL,
                 state='pending',lease_owner=NULL,lease_expires_at=NULL,started_at=NULL,
                 progress='{}',next_attempt_at=MAX(?5,COALESCE(last_rescore_started_at,?5-1800)+1800),
                 updated_at=?5
                 WHERE context_version<>?4 OR state='cancelled' OR (state='completed' AND last_rescore_started_at IS NULL)",
                params![format!("rescore:{key}"),owner.project_id.as_str(),key.as_str(),context.as_str(),now],
            ).await?;
            Ok(())
        })
    }).await
}

/// A reverted source withdraws its desired ranking, including a live holder.
/// Generation fencing prevents late work from restoring progress or applying.
pub async fn cancel_rescore(db: &LocalDb, owner: &Owner, context: &str, now: i64) -> DbResult<()> {
    db.execute(
        "UPDATE queue_placement_jobs SET state='cancelled',context_version=?2,
         generation=generation+1,lease_owner=NULL,lease_expires_at=NULL,
         progress='{}',completed_at=?3,updated_at=?3
         WHERE id=?1 AND kind='rescore' AND state IN ('pending','leased')",
        params![format!("rescore:{}", owner.key()), context, now],
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reinsertion_reopens_completed_job_and_fences_stale_memberships() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(&temp.path().join("reinsertion.db"))
            .await
            .unwrap();
        db.execute("INSERT INTO run_queue(execution_id,issue_id,rank,added_at,membership_id,project_id,owner_key) VALUES('e','i',7,1,'m','new-project','new-owner')",()).await.unwrap();
        db.execute("INSERT INTO queue_placement_jobs(id,kind,execution_id,membership_id,state,progress) VALUES('j','insertion','e','m','completed','{\"old\":true}')",()).await.unwrap();
        db.write(|conn| {
            Box::pin(async move {
                request_reinsertion(conn, "e", "stale", "merge").await?;
                request_reinsertion(conn, "e", "m", "merge").await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(db.query_opt_text("SELECT progress FROM queue_placement_jobs WHERE id='j' AND generation=1 AND state='pending' AND project_id='new-project' AND owner_key='new-owner'",()).await.unwrap().as_deref(),Some("{}"));
        assert_eq!(db.query_opt_text("SELECT json_extract(payload,'$.cause') FROM queue_placements WHERE job_id='j' AND generation=1 AND status='provisional'",()).await.unwrap().as_deref(),Some("merge"));
        let lease = claim(&db, "j", chrono::Utc::now().timestamp(), 30)
            .await
            .unwrap()
            .unwrap();
        db.write(|conn| {
            Box::pin(async move { request_reinsertion(conn, "e", "m", "new premise").await })
        })
        .await
        .unwrap();
        release(&db, &lease, 100, 0, "{\"stale\":true}")
            .await
            .unwrap();
        assert_eq!(db.query_opt_text("SELECT progress FROM queue_placement_jobs WHERE id='j' AND generation=2 AND lease_owner IS NULL",()).await.unwrap().as_deref(),Some("{}"));
        assert_eq!(
            db.query_opt_text(
                "SELECT CAST(rank AS TEXT) FROM run_queue WHERE execution_id='e'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("7")
        );
    }
}
