use super::{DbResult, LocalDb, RowExt};
use crate::turso::params;

pub const ROUTE_FIRING_RETENTION: i64 = 200;

/// A firing journal is read at a glance, not archived, so each content snapshot
/// is bounded. Real payloads (a phone notification, an issue title) sit far
/// under this; the cap only stops one pathological fact from dominating the 200
/// rows a route retains.
pub const SNAPSHOT_CHARS: usize = 2000;

/// Bound a content snapshot for the firing journal, marking any elision so a
/// reader never mistakes a cut for the whole payload.
pub fn firing_snapshot(text: &str) -> Option<String> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let mut bounded: String = text.chars().take(SNAPSHOT_CHARS).collect();
    if bounded.chars().count() < text.chars().count() {
        bounded.push('…');
    }
    Some(bounded)
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewRouteFiring {
    pub route_id: String,
    pub scope_key: String,
    pub project_id: Option<String>,
    pub trigger_source: String,
    pub fact_identity: String,
    /// What the incoming fact said, rendered by its producer at fire time.
    pub fact_summary: Option<String>,
    pub status: String,
    pub drop_reason: Option<String>,
    pub transforms_json: Option<String>,
    pub sink_kind: String,
    pub sink_ref: Option<String>,
    /// The content this firing carried to its sink. Present whenever the firing
    /// produced a payload, delivered or not — `status` says whether it arrived.
    pub payload_text: Option<String>,
    pub error: Option<String>,
    pub created_at: i64,
    /// The fact log row this firing acted on. A firing joins its row by id
    /// rather than by identity, because a state fact's identity legitimately
    /// recurs across transitions.
    pub fact_log_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RouteFiringRecord {
    pub id: String,
    pub route_id: String,
    pub scope_key: String,
    pub seq: i64,
    pub project_id: Option<String>,
    pub trigger_source: String,
    pub fact_identity: String,
    pub fact_summary: Option<String>,
    pub status: String,
    pub drop_reason: Option<String>,
    pub transforms_json: Option<String>,
    pub sink_kind: String,
    pub sink_ref: Option<String>,
    pub payload_text: Option<String>,
    pub error: Option<String>,
    pub created_at: i64,
    pub fact_log_id: Option<i64>,
}
const COLUMNS: &str = "id,route_id,scope_key,seq,project_id,trigger_source,fact_identity,status,drop_reason,transforms_json,sink_kind,sink_ref,error,created_at,fact_summary,payload_text,fact_log_id";
fn from_row(row: &crate::turso::Row) -> DbResult<RouteFiringRecord> {
    Ok(RouteFiringRecord {
        id: row.text(0)?,
        route_id: row.text(1)?,
        scope_key: row.text(2)?,
        seq: row.i64(3)?,
        project_id: row.opt_text(4)?,
        trigger_source: row.text(5)?,
        fact_identity: row.text(6)?,
        status: row.text(7)?,
        drop_reason: row.opt_text(8)?,
        transforms_json: row.opt_text(9)?,
        sink_kind: row.text(10)?,
        sink_ref: row.opt_text(11)?,
        error: row.opt_text(12)?,
        created_at: row.i64(13)?,
        fact_summary: row.opt_text(14)?,
        payload_text: row.opt_text(15)?,
        fact_log_id: row.opt_i64(16)?,
    })
}
pub async fn insert_route_firing(db: &LocalDb, new: NewRouteFiring) -> DbResult<RouteFiringRecord> {
    let mut new = new;
    new.fact_identity = cairn_uri::canonicalize_uri_identity(&new.fact_identity);
    new.sink_ref = new
        .sink_ref
        .map(|value| cairn_uri::canonicalize_uri_identity(&value));
    let id = uuid::Uuid::new_v4().to_string();
    let result_id = id.clone();
    let scope = new.scope_key.clone();
    let route = new.route_id.clone();
    db.write(move |conn| { let new=new.clone(); let id=id.clone(); Box::pin(async move {
        let mut rows=conn.query("SELECT COALESCE(MAX(seq),0)+1 FROM route_firings WHERE scope_key=?1 AND route_id=?2", params![new.scope_key.clone(),new.route_id.clone()]).await?;
        let seq=rows.next().await?.expect("aggregate row").i64(0)?;
        conn.execute("INSERT INTO route_firings (id,route_id,scope_key,seq,project_id,trigger_source,fact_identity,status,drop_reason,transforms_json,sink_kind,sink_ref,error,created_at,fact_summary,payload_text,fact_log_id) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17)", params![id,new.route_id.clone(),new.scope_key.clone(),seq,new.project_id,new.trigger_source,new.fact_identity,new.status,new.drop_reason,new.transforms_json,new.sink_kind,new.sink_ref,new.error,new.created_at,new.fact_summary,new.payload_text,new.fact_log_id]).await?;
        conn.execute("DELETE FROM route_firings WHERE scope_key=?1 AND route_id=?2 AND seq<=?3",params![new.scope_key,new.route_id,seq-ROUTE_FIRING_RETENTION]).await?; Ok(())
    })}).await?;
    let seq = db
        .query_opt_i64("SELECT seq FROM route_firings WHERE id=?1", (result_id,))
        .await?
        .expect("inserted firing");
    get_route_firing(db, &scope, &route, seq)
        .await?
        .ok_or_else(|| super::DbError::internal("inserted route firing disappeared"))
}
pub async fn list_route_firings(
    db: &LocalDb,
    scope: &str,
    route: &str,
    limit: i64,
) -> DbResult<Vec<RouteFiringRecord>> {
    db.query_all(format!("SELECT {COLUMNS} FROM route_firings WHERE scope_key=?1 AND route_id=?2 ORDER BY seq DESC LIMIT ?3"),(scope.to_string(),route.to_string(),limit.clamp(1,ROUTE_FIRING_RETENTION)),from_row).await
}
pub async fn get_route_firing(
    db: &LocalDb,
    scope: &str,
    route: &str,
    seq: i64,
) -> DbResult<Option<RouteFiringRecord>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM route_firings WHERE scope_key=?1 AND route_id=?2 AND seq=?3"
        ),
        (scope.to_string(), route.to_string(), seq),
        from_row,
    )
    .await
}
/// Every firing journaled against one fact log row, oldest first.
pub async fn list_firings_for_fact(
    db: &LocalDb,
    fact_log_id: i64,
) -> DbResult<Vec<RouteFiringRecord>> {
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM route_firings WHERE fact_log_id=?1 ORDER BY created_at, seq"
        ),
        (fact_log_id,),
        from_row,
    )
    .await
}
/// Every firing journaled against any of these fact log rows, oldest first:
/// [`list_firings_for_fact`] for a page of facts in one query.
pub async fn list_firings_for_facts(
    db: &LocalDb,
    fact_log_ids: &[i64],
) -> DbResult<Vec<RouteFiringRecord>> {
    if fact_log_ids.is_empty() {
        return Ok(Vec::new());
    }
    let list = fact_log_ids
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    db.query_all(
        format!(
            "SELECT {COLUMNS} FROM route_firings WHERE fact_log_id IN ({list}) ORDER BY created_at, seq"
        ),
        (),
        from_row,
    )
    .await
}
pub async fn count_route_firings(db: &LocalDb, scope: &str, route: &str) -> DbResult<i64> {
    Ok(db
        .query_opt_i64(
            "SELECT COUNT(*) FROM route_firings WHERE scope_key=?1 AND route_id=?2",
            (scope.to_string(), route.to_string()),
        )
        .await?
        .unwrap_or(0))
}
pub async fn settle_route_firing(
    db: &LocalDb,
    id: &str,
    status: &str,
    drop_reason: Option<&str>,
    sink_ref: Option<&str>,
    error: Option<&str>,
) -> DbResult<bool> {
    let sink_ref = sink_ref.map(cairn_uri::canonicalize_uri_identity);
    Ok(db
        .execute(
            "UPDATE route_firings SET status=?2, drop_reason=?3, sink_ref=COALESCE(?4, sink_ref), error=?5 WHERE id=?1 AND status='delivering'",
            params![
                id.to_string(),
                status.to_string(),
                drop_reason.map(str::to_owned),
                sink_ref,
                error.map(str::to_owned)
            ],
        )
        .await?
        > 0)
}

pub async fn interrupt_delivering_firings(
    db: &LocalDb,
    fact_log_id: Option<i64>,
    error: &str,
) -> DbResult<u64> {
    match fact_log_id {
        Some(id) => {
            db.execute(
                "UPDATE route_firings SET status='interrupted', error=?2 WHERE fact_log_id=?1 AND status='delivering'",
                params![id, error.to_string()],
            )
            .await
        }
        None => {
            db.execute(
                "UPDATE route_firings SET status='interrupted', error=?1 WHERE status='delivering'",
                params![error.to_string()],
            )
            .await
        }
    }
}

pub async fn has_recent_fact(
    db: &LocalDb,
    scope: &str,
    route: &str,
    identity: &str,
    since: i64,
) -> DbResult<bool> {
    let identity = cairn_uri::canonicalize_uri_identity(identity);
    Ok(db.query_opt_i64("SELECT 1 FROM route_firings WHERE scope_key=?1 AND route_id=?2 AND fact_identity=?3 AND status IN ('delivering','fired','dropped','interrupted') AND created_at>=?4 LIMIT 1",(scope.to_string(),route.to_string(),identity,since)).await?.is_some())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn firing(n: i64) -> NewRouteFiring {
        NewRouteFiring {
            route_id: "r".into(),
            scope_key: "workspace".into(),
            project_id: None,
            trigger_source: "attention".into(),
            fact_identity: format!("f{n}"),
            fact_summary: Some(format!("fact {n} needs review")),
            status: "fired".into(),
            drop_reason: None,
            transforms_json: None,
            sink_kind: "channel".into(),
            sink_ref: None,
            payload_text: Some(format!("delivered {n}")),
            error: None,
            created_at: n,
            fact_log_id: None,
        }
    }

    #[tokio::test]
    async fn failed_firings_do_not_poison_dedupe() {
        let db = crate::storage::migrated_test_db("route-failed-dedupe.db").await;
        let mut failed = firing(1);
        failed.fact_identity = "retryable".into();
        failed.status = "failed".into();
        insert_route_firing(&db, failed).await.unwrap();
        assert!(!has_recent_fact(&db, "workspace", "r", "retryable", 0)
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn a_settle_never_overwrites_an_interrupted_firing() {
        let db = crate::storage::migrated_test_db("route-settle-interrupted.db").await;
        let mut begun = firing(1);
        begun.status = "delivering".into();
        begun.fact_log_id = Some(7);
        let begun = insert_route_firing(&db, begun).await.unwrap();
        let mut other = firing(2);
        other.status = "delivering".into();
        other.fact_log_id = Some(8);
        let other = insert_route_firing(&db, other).await.unwrap();

        assert!(has_recent_fact(&db, "workspace", "r", "f1", 0)
            .await
            .unwrap());
        assert_eq!(
            interrupt_delivering_firings(&db, Some(7), "timed out")
                .await
                .unwrap(),
            1
        );
        assert!(
            !settle_route_firing(&db, &begun.id, "fired", None, Some("cairn://p/X/t"), None)
                .await
                .unwrap()
        );
        let settled = get_route_firing(&db, "workspace", "r", begun.seq)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.status, "interrupted");
        assert_eq!(settled.error.as_deref(), Some("timed out"));
        assert!(has_recent_fact(&db, "workspace", "r", "f1", 0)
            .await
            .unwrap());

        let still = get_route_firing(&db, "workspace", "r", other.seq)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(still.status, "delivering", "only row 7's firings settle");
        assert!(
            settle_route_firing(&db, &other.id, "fired", None, Some("cairn://p/X/t"), None)
                .await
                .unwrap()
        );
        let fired = get_route_firing(&db, "workspace", "r", other.seq)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (fired.status.as_str(), fired.sink_ref.as_deref()),
            ("fired", Some("cairn://p/x/t"))
        );
    }

    #[test]
    fn snapshots_bound_content_and_mark_elision() {
        assert_eq!(firing_snapshot("   "), None);
        assert_eq!(firing_snapshot("  hello  ").as_deref(), Some("hello"));
        let long = "é".repeat(SNAPSHOT_CHARS + 10);
        let bounded = firing_snapshot(&long).expect("long text snapshots");
        assert_eq!(bounded.chars().count(), SNAPSHOT_CHARS + 1);
        assert!(bounded.ends_with('…'));
    }
}
