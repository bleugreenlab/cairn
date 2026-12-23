// WHY: The route tracker decides transitions; the store persists its timestamps without inferring connectivity from a restart gap.

use super::{DbError, DbResult, LocalDb, RowExt};
use crate::turso::params;
use serde::{Deserialize, Serialize};

const COLUMNS: &str = "id,host_id,started_at,ended_at,start_evidence,end_evidence,unobserved_gap_from,unobserved_gap_to,offline_notice_acked_at,recovery_notice_acked_at";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HostNetworkEpisode {
    pub id: String,
    pub host_id: String,
    pub started_at: i64,
    pub ended_at: Option<i64>,
    pub start_evidence: String,
    pub end_evidence: Option<String>,
    pub unobserved_gap_from: Option<i64>,
    pub unobserved_gap_to: Option<i64>,
    pub offline_notice_acked_at: Option<i64>,
    pub recovery_notice_acked_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum HostNetworkNotice {
    Offline,
    Recovered,
}

fn from_row(row: &crate::turso::Row) -> DbResult<HostNetworkEpisode> {
    Ok(HostNetworkEpisode {
        id: row.text(0)?,
        host_id: row.text(1)?,
        started_at: row.i64(2)?,
        ended_at: row.opt_i64(3)?,
        start_evidence: row.text(4)?,
        end_evidence: row.opt_text(5)?,
        unobserved_gap_from: row.opt_i64(6)?,
        unobserved_gap_to: row.opt_i64(7)?,
        offline_notice_acked_at: row.opt_i64(8)?,
        recovery_notice_acked_at: row.opt_i64(9)?,
    })
}

pub async fn open_host_network_episode(
    db: &LocalDb,
    host_id: &str,
) -> DbResult<Option<HostNetworkEpisode>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM host_network_episodes WHERE host_id=?1 AND ended_at IS NULL"
        ),
        (host_id.to_string(),),
        from_row,
    )
    .await
}

pub async fn latest_host_network_episode(
    db: &LocalDb,
    host_id: &str,
) -> DbResult<Option<HostNetworkEpisode>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM host_network_episodes WHERE host_id=?1 ORDER BY started_at DESC, rowid DESC LIMIT 1"),
        (host_id.to_string(),),
        from_row,
    )
    .await
}

pub async fn get_host_network_episode(
    db: &LocalDb,
    id: &str,
) -> DbResult<Option<HostNetworkEpisode>> {
    db.query_opt(
        format!("SELECT {COLUMNS} FROM host_network_episodes WHERE id=?1"),
        (id.to_string(),),
        from_row,
    )
    .await
}

pub async fn host_network_episode_overlapping(
    db: &LocalDb,
    host_id: &str,
    from: i64,
    to: i64,
) -> DbResult<Option<HostNetworkEpisode>> {
    db.query_opt(
        format!(
            "SELECT {COLUMNS} FROM host_network_episodes WHERE host_id=?1 AND started_at<=?3 AND (ended_at IS NULL OR ended_at>=?2) ORDER BY started_at DESC, rowid DESC LIMIT 1"
        ),
        params![host_id.to_string(), from, to],
        from_row,
    )
    .await
}

pub async fn begin_host_network_episode(
    db: &LocalDb,
    id: &str,
    host_id: &str,
    started_at: i64,
    evidence: &str,
) -> DbResult<HostNetworkEpisode> {
    let values = (id.to_string(), host_id.to_string(), evidence.to_string());
    db.write(move |conn| {
        let (id, host_id, evidence) = values.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO host_network_episodes(id,host_id,started_at,start_evidence) VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",
                params![id, host_id, started_at, evidence],
            )
            .await?;
            Ok(())
        })
    })
    .await?;
    open_host_network_episode(db, host_id)
        .await?
        .ok_or_else(|| DbError::internal("opened host network episode disappeared"))
}

pub async fn end_host_network_episode(
    db: &LocalDb,
    id: &str,
    ended_at: i64,
    evidence: &str,
) -> DbResult<bool> {
    let values = (id.to_string(), evidence.to_string());
    let closed = db
        .write(move |conn| {
            let (id, evidence) = values.clone();
            Box::pin(async move {
                let closed = conn
                    .execute(
                        "UPDATE host_network_episodes SET ended_at=?2,end_evidence=?3 WHERE id=?1 AND ended_at IS NULL",
                        params![id.clone(), ended_at, evidence],
                    )
                    .await?;
                conn.execute(
                    "UPDATE runtime_admission_requests SET network_wait_episode_id=NULL,network_wait_since=NULL WHERE network_wait_episode_id=?1 AND network_wait_episode_id IS NOT NULL",
                    (id,),
                )
                .await?;
                Ok(closed == 1)
            })
        })
        .await?;
    if closed {
        db.provider_admission_changed();
    }
    Ok(closed)
}

pub async fn record_host_network_gap(db: &LocalDb, id: &str, from: i64, to: i64) -> DbResult<()> {
    db.execute(
        "UPDATE host_network_episodes SET unobserved_gap_from=COALESCE(unobserved_gap_from,?2),unobserved_gap_to=?3 WHERE id=?1",
        params![id.to_string(), from, to],
    )
    .await
    .map(|_| ())
}

pub async fn acknowledge_host_network_notice(
    db: &LocalDb,
    id: &str,
    notice: HostNetworkNotice,
    now: i64,
) -> DbResult<bool> {
    let sql = match notice {
        HostNetworkNotice::Offline => "UPDATE host_network_episodes SET offline_notice_acked_at=?2 WHERE id=?1 AND offline_notice_acked_at IS NULL",
        HostNetworkNotice::Recovered => "UPDATE host_network_episodes SET recovery_notice_acked_at=?2 WHERE id=?1 AND ended_at IS NOT NULL AND recovery_notice_acked_at IS NULL",
    };
    Ok(db.execute(sql, params![id.to_string(), now]).await? == 1)
}

pub const NOTICE_DELIVERY_LEASE_S: i64 = 30;

pub async fn claim_host_network_notice(
    db: &LocalDb,
    id: &str,
    notice: HostNetworkNotice,
    client: &str,
    now: i64,
) -> DbResult<bool> {
    let sql = match notice {
        HostNetworkNotice::Offline => "UPDATE host_network_episodes SET offline_notice_claimed_by=?2,offline_notice_claimed_at=?3 WHERE id=?1 AND ended_at IS NULL AND offline_notice_acked_at IS NULL AND (offline_notice_claimed_by IS NULL OR offline_notice_claimed_by=?2 OR offline_notice_claimed_at < ?3 - ?4)",
        HostNetworkNotice::Recovered => "UPDATE host_network_episodes SET recovery_notice_claimed_by=?2,recovery_notice_claimed_at=?3 WHERE id=?1 AND ended_at IS NOT NULL AND recovery_notice_acked_at IS NULL AND (recovery_notice_claimed_by IS NULL OR recovery_notice_claimed_by=?2 OR recovery_notice_claimed_at < ?3 - ?4)",
    };
    Ok(db
        .execute(
            sql,
            params![
                id.to_string(),
                client.to_string(),
                now,
                NOTICE_DELIVERY_LEASE_S
            ],
        )
        .await?
        == 1)
}

pub async fn host_network_waiting_count(db: &LocalDb, id: &str) -> DbResult<u64> {
    db.query_one(
        "SELECT COUNT(*) FROM runtime_admission_requests WHERE network_wait_episode_id=?1 AND network_wait_episode_id IS NOT NULL AND state='queued'",
        (id.to_string(),),
        |row| row.i64(0),
    )
    .await
    .map(|count| u64::try_from(count).unwrap_or(0))
}

#[allow(clippy::too_many_arguments)]
pub async fn return_lease_for_host_network(
    db: &LocalDb,
    request_id: &str,
    owner: &str,
    generation: i64,
    episode_id: &str,
    now: i64,
) -> DbResult<bool> {
    let values = (
        request_id.to_string(),
        owner.to_string(),
        episode_id.to_string(),
    );
    let changed = db
        .write(move |conn| {
            let (request_id, owner, episode_id) = values.clone();
            Box::pin(async move {
                let rows = conn
                    .query(
                        "UPDATE runtime_admission_requests
                            SET state='queued',lease_owner=NULL,lease_expires_at=NULL,
                                network_wait_episode_id=?4,network_wait_since=?5,updated_at=?5
                          WHERE request_id=?1 AND lease_owner=?2 AND lease_generation=?3 AND state='leased'
                          RETURNING request_id,claim_json",
                        params![request_id, owner, generation, episode_id, now],
                    )
                    .await?;
                super::runtime_admission::unpin_returned_claims(conn, rows).await
            })
        })
        .await?;
    if changed > 0 {
        db.provider_admission_changed();
    }
    Ok(changed == 1)
}

// WHY: The fixed UTC offset labels the 24-hour buckets; it does not adjust boundaries for daylight-saving changes.
pub const HOST_OFFLINE_DAILY_SQL: &str = "WITH RECURSIVE days(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM days WHERE n + 1 < ?2) \
 SELECT date(?1 + days.n * 86400 + ?3, 'unixepoch'), \
 (SELECT COUNT(*) FROM runs r WHERE r.exited_at >= ?1 + days.n * 86400 AND r.exited_at < ?1 + (days.n + 1) * 86400 \
   AND r.exit_reason = 'host_offline'), \
 (SELECT COUNT(*) FROM runs r WHERE r.exited_at >= ?1 + days.n * 86400 AND r.exited_at < ?1 + (days.n + 1) * 86400 \
   AND r.exit_reason = 'session_start_failed' \
   AND (lower(r.error_message) LIKE '%timed out%' OR lower(r.error_message) LIKE '%timeout%' \
     OR lower(r.error_message) LIKE '%connect%')) \
 FROM days ORDER BY days.n";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostOfflineDay {
    pub day: String,
    pub host_offline: i64,
    pub start_failed_network: i64,
}

pub async fn host_offline_daily(
    db: &LocalDb,
    first_local_midnight: i64,
    days: i64,
    utc_offset_s: i64,
) -> DbResult<Vec<HostOfflineDay>> {
    db.query_all(
        HOST_OFFLINE_DAILY_SQL,
        params![first_local_midnight, days, utc_offset_s],
        |row| {
            Ok(HostOfflineDay {
                day: row.text(0)?,
                host_offline: row.i64(1)?,
                start_failed_network: row.i64(2)?,
            })
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_daily_reading_counts_attributed_and_unattributed_start_failures() {
        let db = crate::storage::migrated_test_db("host-offline-daily.db").await;
        let midnight = 1_796_716_800;
        let pst = -8 * 3_600;
        let mut script = String::new();
        for (i, (offset, reason, error)) in [
            (
                61_000,
                "session_start_failed",
                "Antigravity ACP `session/new` timed out after 30s",
            ),
            (
                61_100,
                "session_start_failed",
                "Antigravity ACP `session/resume` timed out after 30s",
            ),
            (
                61_200,
                "session_start_failed",
                "failed to connect to api.anthropic.com",
            ),
            (
                61_300,
                "session_start_failed",
                "authentication failed: invalid key",
            ),
            (
                61_400,
                "host_offline",
                "Antigravity ACP `session/new` timed out after 30s",
            ),
            (2 * 86_400 + 10, "session_start_failed", "request timeout"),
            (86_400 * 4, "session_start_failed", "timed out"),
        ]
        .into_iter()
        .enumerate()
        {
            script.push_str(&format!(
                "INSERT INTO runs(id,status,error_message,exited_at,created_at,updated_at,exit_reason) VALUES('r{i}','crashed','{error}',{},1,1,'{reason}');",
                midnight + offset
            ));
        }
        db.execute_script(script).await.unwrap();
        let days = host_offline_daily(&db, midnight, 3, pst).await.unwrap();
        assert_eq!(
            days,
            vec![
                HostOfflineDay {
                    day: "2026-12-08".into(),
                    host_offline: 1,
                    start_failed_network: 3
                },
                HostOfflineDay {
                    day: "2026-12-09".into(),
                    host_offline: 0,
                    start_failed_network: 0
                },
                HostOfflineDay {
                    day: "2026-12-10".into(),
                    host_offline: 0,
                    start_failed_network: 1
                },
            ]
        );
    }

    #[tokio::test]
    async fn one_open_episode_per_host_closes_once_and_owes_each_notice_until_acked() {
        let db = crate::storage::migrated_test_db("host-network-episodes.db").await;
        let first = begin_host_network_episode(&db, "a", "mac", 100, "no_route")
            .await
            .unwrap();
        let again = begin_host_network_episode(&db, "b", "mac", 105, "no_route")
            .await
            .unwrap();
        assert_eq!(again, first, "a second open is the episode already open");
        assert_eq!(first.started_at, 100);

        assert!(
            !acknowledge_host_network_notice(&db, "a", HostNetworkNotice::Recovered, 101)
                .await
                .unwrap(),
            "an open episode has no recovery to acknowledge"
        );
        assert!(
            acknowledge_host_network_notice(&db, "a", HostNetworkNotice::Offline, 102)
                .await
                .unwrap()
        );
        assert!(
            !acknowledge_host_network_notice(&db, "a", HostNetworkNotice::Offline, 103)
                .await
                .unwrap(),
            "the first acknowledgement stands"
        );

        assert!(
            !claim_host_network_notice(&db, "a", HostNetworkNotice::Recovered, "w1", 150)
                .await
                .unwrap(),
            "an open episode has no recovery to deliver"
        );
        assert!(end_host_network_episode(&db, "a", 200, "route")
            .await
            .unwrap());
        assert!(!end_host_network_episode(&db, "a", 300, "route")
            .await
            .unwrap());
        let closed = get_host_network_episode(&db, "a").await.unwrap().unwrap();
        assert_eq!(closed.ended_at, Some(200));
        assert_eq!(closed.offline_notice_acked_at, Some(102));
        assert!(open_host_network_episode(&db, "mac")
            .await
            .unwrap()
            .is_none());

        let claim = |client: &'static str, at: i64| {
            claim_host_network_notice(&db, "a", HostNetworkNotice::Recovered, client, at)
        };
        assert!(claim("w1", 210).await.unwrap());
        assert!(!claim("w2", 211).await.unwrap(), "a second window waits");
        assert!(
            claim("w1", 212).await.unwrap(),
            "the holder may claim again"
        );
        assert!(
            claim("w2", 212 + NOTICE_DELIVERY_LEASE_S + 1)
                .await
                .unwrap(),
            "a lapsed claim passes on"
        );
        assert!(
            acknowledge_host_network_notice(&db, "a", HostNetworkNotice::Recovered, 250)
                .await
                .unwrap()
        );
        assert!(!claim("w3", 999).await.unwrap(), "acknowledged is final");

        let next = begin_host_network_episode(&db, "c", "mac", 400, "no_route")
            .await
            .unwrap();
        assert_eq!(next.id, "c", "a later outage is a new episode");
        assert_eq!(
            latest_host_network_episode(&db, "mac")
                .await
                .unwrap()
                .unwrap()
                .id,
            "c"
        );
    }
}
