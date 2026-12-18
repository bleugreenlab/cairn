use super::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerKind {
    Promotion,
    FilteredReceipt,
}

impl LedgerKind {
    pub fn table(self) -> &'static str {
        match self {
            Self::Promotion => "check_main_promotions",
            Self::FilteredReceipt => "check_main_filtered_receipts",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRevision {
    pub source: String,
    pub defined_by_commit_sha: Option<String>,
    pub config_project_id: Option<String>,
    pub config_store_sha: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LedgerWrite {
    pub project_id: String,
    pub landed_commit_sha: String,
    pub check_name: String,
    pub verdict_platform: String,
    pub source_observation_id: String,
    pub tree_hash: String,
    pub input_hash: String,
    pub environment_fingerprint: String,
    pub verdict_environment_hash: String,
    pub result_schema_version: i64,
    pub landed_revision: StoredRevision,
    pub base_commit_sha: String,
    pub publication_id: String,
    pub promoted_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerEntry {
    pub source_observation_id: String,
    pub landed_commit_sha: String,
    pub landed_revision: StoredRevision,
}

const ENTRY_COLUMNS: &str = "source_observation_id, landed_commit_sha, landed_config_source,
     landed_defined_by_commit_sha, landed_config_project_id, landed_config_store_sha";

fn entry(row: &crate::turso::Row) -> DbResult<LedgerEntry> {
    Ok(LedgerEntry {
        source_observation_id: row.text(0)?,
        landed_commit_sha: row.text(1)?,
        landed_revision: StoredRevision {
            source: row.text(2)?,
            defined_by_commit_sha: row.opt_text(3)?,
            config_project_id: row.opt_text(4)?,
            config_store_sha: row.opt_text(5)?,
        },
    })
}

pub async fn record(db: &LocalDb, kind: LedgerKind, write: LedgerWrite) -> DbResult<bool> {
    let sql = format!(
        "INSERT INTO {} (project_id, landed_commit_sha, check_name, verdict_platform,
             source_observation_id, tree_hash, input_hash, environment_fingerprint,
             verdict_environment_hash, result_schema_version, landed_config_source,
             landed_defined_by_commit_sha, landed_config_project_id, landed_config_store_sha,
             base_commit_sha, publication_id, promoted_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)
         ON CONFLICT (source_observation_id, landed_commit_sha) DO NOTHING",
        kind.table()
    );
    let changed = db
        .write(move |conn| {
            let sql = sql.clone();
            let w = write.clone();
            Box::pin(async move {
                Ok(conn
                    .execute(
                        &sql,
                        crate::turso::params![
                            w.project_id,
                            w.landed_commit_sha,
                            w.check_name,
                            w.verdict_platform,
                            w.source_observation_id,
                            w.tree_hash,
                            w.input_hash,
                            w.environment_fingerprint,
                            w.verdict_environment_hash,
                            w.result_schema_version,
                            w.landed_revision.source,
                            w.landed_revision.defined_by_commit_sha,
                            w.landed_revision.config_project_id,
                            w.landed_revision.config_store_sha,
                            w.base_commit_sha,
                            w.publication_id,
                            w.promoted_at
                        ],
                    )
                    .await?)
            })
        })
        .await?;
    Ok(changed == 0)
}

pub async fn recorded(
    db: &LocalDb,
    project_id: &str,
    source_observation_id: &str,
    landed_commit_sha: &str,
) -> DbResult<Option<LedgerKind>> {
    for kind in [LedgerKind::Promotion, LedgerKind::FilteredReceipt] {
        let found = db
            .query_opt(
                format!(
                    "SELECT 1 FROM {} WHERE source_observation_id = ?1 AND landed_commit_sha = ?2
                        AND project_id = ?3",
                    kind.table()
                ),
                (
                    source_observation_id.to_string(),
                    landed_commit_sha.to_string(),
                    project_id.to_string(),
                ),
                |row| row.i64(0),
            )
            .await?;
        if found.is_some() {
            return Ok(Some(kind));
        }
    }
    Ok(None)
}

pub async fn filtered_receipt_on(
    db: &LocalDb,
    project_id: &str,
    landed_commit_sha: &str,
    check_name: &str,
    verdict_platform: &str,
) -> DbResult<Option<LedgerEntry>> {
    db.query_opt(
        format!(
            "SELECT {ENTRY_COLUMNS} FROM check_main_filtered_receipts
              WHERE project_id = ?1 AND landed_commit_sha = ?2 AND check_name = ?3
                AND verdict_platform = ?4
              ORDER BY promoted_at DESC LIMIT 1"
        ),
        (
            project_id.to_string(),
            landed_commit_sha.to_string(),
            check_name.to_string(),
            verdict_platform.to_string(),
        ),
        entry,
    )
    .await
}

pub async fn promotions(
    db: &LocalDb,
    project_id: &str,
    check_name: &str,
    verdict_platform: &str,
    landed_commit_sha: Option<&str>,
    limit: i64,
) -> DbResult<Vec<LedgerEntry>> {
    if let Some(landed) = landed_commit_sha {
        return promotions_on_commits(
            db,
            project_id,
            check_name,
            verdict_platform,
            vec![landed.to_string()],
            limit,
        )
        .await
        .map(|(found, _)| found);
    }
    db.query_all(
        format!(
            "SELECT {ENTRY_COLUMNS} FROM check_main_promotions
                    INDEXED BY idx_check_main_promotions_recent
              WHERE project_id = ?1 AND check_name = ?2 AND verdict_platform = ?3
              ORDER BY promoted_at DESC LIMIT ?4"
        ),
        (
            project_id.to_string(),
            check_name.to_string(),
            verdict_platform.to_string(),
            limit,
        ),
        entry,
    )
    .await
}

pub async fn promotions_on_commits(
    db: &LocalDb,
    project_id: &str,
    check_name: &str,
    verdict_platform: &str,
    commits: Vec<String>,
    limit: i64,
) -> DbResult<(Vec<LedgerEntry>, bool)> {
    let (project_id, check_name, verdict_platform) = (
        project_id.to_string(),
        check_name.to_string(),
        verdict_platform.to_string(),
    );
    let sql = format!(
        "SELECT {ENTRY_COLUMNS} FROM check_main_promotions INDEXED BY idx_check_main_promotions_landed
          WHERE project_id = ?1 AND landed_commit_sha = ?2 AND check_name = ?3
            AND verdict_platform = ?4
          ORDER BY promoted_at DESC LIMIT ?5"
    );
    db.read(move |conn| {
        let (sql, commits) = (sql.clone(), commits.clone());
        let (project_id, check_name, verdict_platform) = (
            project_id.clone(),
            check_name.clone(),
            verdict_platform.clone(),
        );
        Box::pin(async move {
            let (mut found, mut full) = (Vec::new(), false);
            for commit in commits {
                let mut rows = conn
                    .query(
                        &sql,
                        (
                            project_id.clone(),
                            commit,
                            check_name.clone(),
                            verdict_platform.clone(),
                            limit,
                        ),
                    )
                    .await?;
                let mut read = 0;
                while let Some(row) = rows.next().await? {
                    found.push(entry(&row)?);
                    read += 1;
                }
                full |= read >= limit;
            }
            Ok((found, full))
        })
    })
    .await
}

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

pub async fn promotion(
    db: &LocalDb,
    source_observation_id: &str,
    landed_commit_sha: &str,
) -> DbResult<Option<LedgerEntry>> {
    db.query_opt(
        format!(
            "SELECT {ENTRY_COLUMNS} FROM check_main_promotions
              WHERE source_observation_id = ?1 AND landed_commit_sha = ?2"
        ),
        (
            source_observation_id.to_string(),
            landed_commit_sha.to_string(),
        ),
        entry,
    )
    .await
}

pub fn promoted_onto(observation: &str, commit: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM check_main_promotions pm
                  WHERE pm.source_observation_id = {observation}.id
                    AND pm.landed_commit_sha = {commit})"
    )
}
