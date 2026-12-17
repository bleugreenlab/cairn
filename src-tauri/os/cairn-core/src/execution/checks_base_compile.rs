//! Compiler evidence for automatic review lanes and read-only incident advisories.
mod advisory;
mod evaluator;

pub(crate) use advisory::{launch_advisory, run_advisory};
mod policy;
mod review;
pub(crate) mod store;

pub(crate) use review::{
    attribute_review_compile, hold_line, recheck_compile_holds, review_compile_proofs,
    ReviewCompileGate,
};

use crate::execution::checks::{StoredCompileEvidence, MAIN_COMPILE_LANES};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

const PLATFORMS: &[&str] = &["macos", "linux", "windows"];

const COMPLETE: &str = "idx_check_observations_commit_candidates";
const PARTIAL: &str = "idx_check_observations_partial_compile";

/// An incomplete row is a candidate only for the compile record it carries,
/// and a failure recorded with structured diagnostics but no signature is no
/// record to the scheduler. It is left out in SQL, so it never takes a place
/// under the query's row bound.
const PARTIAL_CONDITION: &str = "complete = 0 AND compile_diagnostic_json IS NOT NULL
    AND NOT (json_extract(compile_diagnostic_json, '$.kind') = 'failed'
             AND json_extract(compile_diagnostic_json, '$.fingerprint') IS NULL)";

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

/// A complete row promoted from the merge queue onto an ancestry commit: main's
/// row there, admitted as a `cadence = 'main'` row is, and read at the landed
/// commit. Its compile evidence is the source observation's own.
fn promoted_query() -> String {
    "SELECT o.id, o.public_handle, o.verdict, o.output_tail, o.ran_at, o.compile_diagnostic_json, pm.landed_commit_sha, COALESCE(o.number, 0)
        FROM json_each(?4) AS ancestry
        CROSS JOIN check_main_promotions pm INDEXED BY idx_check_main_promotions_landed
        CROSS JOIN check_result_observations o
        WHERE pm.project_id=?1 AND pm.landed_commit_sha=ancestry.value AND pm.check_name=?2
          AND pm.verdict_platform=?3 AND o.id=pm.source_observation_id
          AND o.ran_at>=?5 AND o.failure_kind IS NULL AND o.complete = 1
          AND ((o.verdict='failed' AND o.exit_code!=0) OR (o.verdict='passed' AND o.exit_code=0))
        LIMIT 1025"
        .to_string()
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
                query(PARTIAL, PARTIAL_CONDITION),
                promoted_query(),
            ];
            let mut found = Vec::new();
            for &lane in MAIN_COMPILE_LANES {
                for &platform in PLATFORMS {
                    for (index, sql) in queries.iter().enumerate() {
                        let mut rows = if index + 1 == queries.len() {
                            conn.query(
                                sql,
                                params![
                                    project.as_str(),
                                    lane,
                                    platform,
                                    ancestry.as_str(),
                                    cutoff
                                ],
                            )
                            .await?
                        } else {
                            conn.query(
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
                            .await?
                        };
                        let mut count = 0;
                        while let Some(row) = rows.next().await? {
                            count += 1;
                            if count > 1024 {
                                return Err(DbError::Row(
                                    "main compile evidence exceeded the lane bound".into(),
                                ));
                            }
                            let evidence: Option<StoredCompileEvidence> = row
                                .opt_text(5)?
                                .map(|json| serde_json::from_str(&json))
                                .transpose()
                                .map_err(|e| DbError::Row(e.to_string()))?;
                            // A complete row's failure recorded with structured
                            // diagnostics but no signature reads as the NULL it
                            // would otherwise be: no witness, no recovery pair.
                            let evidence = evidence.filter(StoredCompileEvidence::has_signature);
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
        for (index, condition) in [(COMPLETE, "complete = 1"), (PARTIAL, PARTIAL_CONDITION)] {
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

    /// A failure recorded with rustc's structured diagnostics and no text
    /// signature is loaded exactly as a NULL column: an incomplete row is not
    /// a candidate at all, even past the query's row bound, and a complete one
    /// carries no evidence.
    #[tokio::test]
    async fn a_signature_less_compile_record_loads_as_null() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("structured-only.db"))
            .await
            .unwrap();
        let structured = r#"{"kind":"failed","command":"bun run check:rust","diagnostics":[{"code":"E0061","message":"m","package":"cairn-core","primary":{"file":"src-tauri/os/cairn-core/src/lib.rs","line":5}}]}"#;
        let signed = r#"{"kind":"failed","command":"bun run check:rust","fingerprint":{"crates":["cairn-core"],"diagnostics":[]}}"#;
        db.execute_script(format!(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','cairn','/tmp/repo',1,1);
             INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms,
                cadence, output_tail, verdict_platform, compile_diagnostic_json)
             VALUES
               ('complete-structured','p','base','tree','rust-lint','i2','env',1,'failed',1,1,1,1,40000000000,5,'main','','linux','{structured}'),
               ('partial-signed','p','base','tree','rust-tests','i3','env',101,'failed',0,1,1,1,40000000000,5,'main','','linux','{signed}');
             WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<1100)
             INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms,
                cadence, output_tail, verdict_platform, compile_diagnostic_json)
             SELECT 'partial-structured-'||x,'p','base','tree','rust-tests','s'||x,'env',101,'failed',0,1,1,1,40000000000,5,'main','','linux','{structured}' FROM n;"
        ))
        .await
        .unwrap();
        let found = candidates(&db, "p", &["base".into()], 40_000_000_000)
            .await
            .unwrap();
        let mut rows = found
            .iter()
            .map(|row| (row.id.as_str(), row.evidence.is_some()))
            .collect::<Vec<_>>();
        rows.sort_unstable();
        assert_eq!(
            rows,
            [("complete-structured", false), ("partial-signed", true)]
        );
    }
}
