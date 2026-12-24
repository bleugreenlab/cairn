use super::{DbResult, LocalDb, RowExt};

pub async fn newest_promoted_run(
    db: &LocalDb,
    project_id: &str,
    check_name: &str,
    verdict_platform: &str,
) -> DbResult<Option<(String, i64)>> {
    db.query_opt(
        "SELECT pm.landed_commit_sha, o.ran_at
           FROM check_main_promotions pm INDEXED BY idx_check_main_promotions_recent
           JOIN check_result_observations o ON o.id = pm.source_observation_id
          WHERE pm.project_id = ?1 AND pm.check_name = ?2 AND pm.verdict_platform = ?3
            AND o.complete = 1
          ORDER BY pm.promoted_at DESC LIMIT 1",
        (
            project_id.to_string(),
            check_name.to_string(),
            verdict_platform.to_string(),
        ),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
}
