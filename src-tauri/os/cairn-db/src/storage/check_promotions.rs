//! Main's ledger entries for landed merge-queue batch observations
//! (docs/checks.md, "Promotion to main's ledger").
//!
//! Neither table copies an observation. A **promotion** says one immutable
//! `merge_queue` observation is main's verdict for a lane at the commit main
//! landed, and main's readers resolve it to that observation with its commit
//! projected to the landed one. A **filtered receipt** records a green scoped
//! batch run at a landing; only the main cadence's merge scheduling reads it,
//! and no reader of main's result ever does. The migration's source triggers
//! refuse any row whose source does not qualify, so the tables cannot hold a
//! promotion of a red or filtered run whatever a caller asks.

use super::{DbResult, LocalDb, RowExt};

/// Which of the two tables a row lives in.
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

/// The governing configuration revision at the landed commit, in the storage
/// coordinates `check_result_observations` uses (`config_source`, ...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRevision {
    pub source: String,
    pub defined_by_commit_sha: Option<String>,
    pub config_project_id: Option<String>,
    pub config_store_sha: Option<String>,
}

/// One row to write into either table.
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

/// A stored row as the readers need it.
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

/// Writes `write` into `kind`'s table in one transaction. `Ok(true)` when the
/// row for `(source_observation_id, landed_commit_sha)` already existed, in
/// which case nothing changed.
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

/// Which table already holds `(source_observation_id, landed_commit_sha)` for
/// `project_id`.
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

/// The newest filtered receipt for one lane at `landed_commit_sha`.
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

/// One lane's promotions: those onto `landed_commit_sha` when it is given,
/// otherwise the newest `limit` by when they were promoted.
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

/// One lane's promotions onto each of `commits`, at most `limit` per commit,
/// in one read: one seek per commit. The flag is whether any commit's read came
/// back full, so older promotions there went unread.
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

/// The lane's newest promotion that is a complete row: its landed commit and
/// when its source observation finished.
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

/// One promotion by its key.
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

/// A predicate, for a statement over `check_result_observations` aliased
/// `observation`, that the row is promoted onto the commit bound at `commit`
/// (a placeholder such as `?2`). Every reader of main's result at an exact
/// commit ORs it beside its own `commit_sha` match, and it seeks the
/// `(source_observation_id, landed_commit_sha)` key.
pub fn promoted_onto(observation: &str, commit: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM check_main_promotions pm
                  WHERE pm.source_observation_id = {observation}.id
                    AND pm.landed_commit_sha = {commit})"
    )
}
