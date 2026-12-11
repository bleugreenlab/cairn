//! Compiler evidence for automatic review lanes.
mod evaluator;
mod policy;
mod review;
pub(crate) mod store;

pub(crate) use review::{
    attribute_review_compile, hold_line, recheck_compile_holds, review_compile_proofs,
    ReviewCompileGate,
};

use crate::execution::checks::{StoredCompileEvidence, MAIN_COMPILE_LANES};
use crate::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

const PLATFORMS: &[&str] = &["macos", "linux", "windows"];

const COMPLETE: &str = "idx_check_observations_commit_candidates";
const PARTIAL: &str = "idx_check_observations_partial_compile";

struct Candidate {
    id: String,
    handle: Option<String>,
    number: u64,
    commit: String,
    platform: &'static str,
    passed: bool,
    output: String,
    ran_at: i64,
    evidence: Option<StoredCompileEvidence>,
}

fn query(index: &str, condition: &str) -> String {
    format!(
        "SELECT check_result_observations.id, public_handle, verdict, output_tail, ran_at, compile_diagnostic_json, commit_sha, COALESCE(number, 0)
        FROM json_each(?4) AS ancestry
        CROSS JOIN check_result_observations INDEXED BY {index}
        WHERE project_id=?1 AND check_name=?2 AND verdict_platform=?3 AND commit_sha=ancestry.value
          AND ran_at>=?5 AND failure_kind IS NULL AND {condition}
          AND (cadence='main' OR (
             cadence IN ('review','manual') AND ran_at>=?6
             AND COALESCE(selection,'') NOT IN ('partial','filtered','empty')
             AND EXISTS (
                SELECT 1 FROM main_incident_sources s
                WHERE s.project_id=check_result_observations.project_id
                  AND s.event_key='observation:' || check_result_observations.id
                  AND s.commit_sha=check_result_observations.commit_sha
                  AND s.check_name=check_result_observations.check_name
             )
          ))
          AND ((verdict='failed' AND exit_code!=0) OR (verdict='passed' AND exit_code=0))
        LIMIT 1025"
    )
}

async fn candidates(
    db: &LocalDb,
    project: &str,
    ancestry: &[String],
    now_ms: i64,
) -> DbResult<Vec<Candidate>> {
    let cutoff = now_ms
        .saturating_sub(cairn_db::storage::retention::observation_window_days("main") * 86_400_000);
    let adopted_cutoff = now_ms.saturating_sub(
        cairn_db::storage::retention::observation_window_days("review") * 86_400_000,
    );
    let project = project.to_string();
    let ancestry = serde_json::to_string(ancestry).map_err(|e| DbError::Row(e.to_string()))?;
    db.read(|conn| {
        let project = project.clone();
        let ancestry = ancestry.clone();
        Box::pin(async move {
            let queries = [
                query(COMPLETE, "complete = 1"),
                query(
                    PARTIAL,
                    "complete = 0 AND compile_diagnostic_json IS NOT NULL",
                ),
            ];
            let mut found = Vec::new();
            for &lane in MAIN_COMPILE_LANES {
                for &platform in PLATFORMS {
                    for sql in &queries {
                        let mut rows = conn
                            .query(
                                sql,
                                params![
                                    project.as_str(),
                                    lane,
                                    platform,
                                    ancestry.as_str(),
                                    cutoff,
                                    adopted_cutoff
                                ],
                            )
                            .await?;
                        let mut count = 0;
                        while let Some(row) = rows.next().await? {
                            count += 1;
                            if count > 1024 {
                                return Err(DbError::Row(
                                    "main compile evidence exceeded the lane bound".into(),
                                ));
                            }
                            let evidence = row
                                .opt_text(5)?
                                .map(|json| serde_json::from_str(&json))
                                .transpose()
                                .map_err(|e| DbError::Row(e.to_string()))?;
                            found.push(Candidate {
                                id: row.text(0)?,
                                handle: row.opt_text(1)?,
                                number: u64::try_from(row.i64(7)?).unwrap_or_default(),
                                commit: row.text(6)?,
                                platform,
                                passed: row.text(2)? == "passed",
                                output: row.text(3)?,
                                ran_at: row.i64(4)?,
                                evidence,
                            });
                        }
                    }
                }
            }
            Ok(found)
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ancestry_compile_queries_seek_the_measured_lane() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("main-evidence.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','cairn','/tmp/repo',1,1);
             WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<100)
             INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms,
                cadence, output_tail, verdict_platform)
             SELECT 'id-'||x,'p',CASE WHEN x>=99 THEN 'base' ELSE 'side' END,
                    'tree','macos-compile','input','env',101,'failed',1,1,1,1,
                    CASE WHEN x=100 THEN 0 ELSE 40000000000 END,5,'main','','macos' FROM n;",
        )
        .await
        .unwrap();
        for (index, condition) in [
            (COMPLETE, "complete = 1"),
            (
                PARTIAL,
                "complete = 0 AND compile_diagnostic_json IS NOT NULL",
            ),
        ] {
            let sql = format!("EXPLAIN QUERY PLAN {}", query(index, condition));
            let lines = db
                .query_all(
                    sql,
                    params!["p", "macos-compile", "macos", r#"["base"]"#, 1i64, 1i64],
                    |row| row.text(3),
                )
                .await
                .unwrap();
            assert!(
                lines
                    .iter()
                    .any(|line| line.contains("SEARCH") && line.contains(index)),
                "{lines:?}"
            );
            assert!(
                !lines
                    .iter()
                    .any(|line| line.contains("SCAN check_result_observations")),
                "{lines:?}"
            );
        }
        let found = candidates(&db, "p", &["base".into()], 40_000_000_000)
            .await
            .unwrap();
        assert_eq!(
            found.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
            ["id-99"]
        );
    }
}
