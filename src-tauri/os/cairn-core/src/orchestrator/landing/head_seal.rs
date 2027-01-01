use cairn_core_base::jj::AcceptedAdvanceDrops;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[doc(hidden)]
pub const SEALS_KEPT_PER_BRANCH: i64 = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadSeal {
    pub sealed_head: String,
    pub source_head: String,
    pub base_commit: String,
    pub tree: String,
    pub retires_head: Option<String>,
}

pub async fn record(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    seal: &HeadSeal,
) -> Result<(), String> {
    let (project, branch, seal) = (project_id.to_string(), branch.to_string(), seal.clone());
    db.write(move |conn| {
        let (project, branch, seal) = (project.clone(), branch.clone(), seal.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT INTO landing_head_seals
                   (project_id, branch, sealed_head, source_head, base_commit, tree, sealed_at,
                    retires_head)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(project_id, branch, sealed_head) DO NOTHING",
                params![
                    project.as_str(),
                    branch.as_str(),
                    seal.sealed_head.as_str(),
                    seal.source_head.as_str(),
                    seal.base_commit.as_str(),
                    seal.tree.as_str(),
                    chrono::Utc::now().timestamp(),
                    seal.retires_head.as_deref(),
                ],
            )
            .await?;
            // WHY: a retirement is the only record that a lost merge names its head, so it outlives
            // the ordinary seals.
            conn.execute(
                "DELETE FROM landing_head_seals
                  WHERE project_id = ?1 AND branch = ?2 AND retires_head IS NULL
                    AND sealed_head NOT IN (
                        SELECT kept.sealed_head FROM landing_head_seals kept
                         WHERE kept.project_id = ?1 AND kept.branch = ?2
                           AND kept.retires_head IS NULL
                         ORDER BY kept.sealed_at DESC, kept.rowid DESC LIMIT ?3)",
                params![project.as_str(), branch.as_str(), SEALS_KEPT_PER_BRANCH],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("the sealed head was not recorded: {error}"))
}

pub async fn recorded(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<HeadSeal>, String> {
    db.query_all(
        "SELECT sealed_head, source_head, base_commit, tree, retires_head FROM landing_head_seals
          WHERE project_id = ?1 AND branch = ?2
          ORDER BY sealed_at DESC, rowid DESC",
        params![project_id.to_string(), branch.to_string()],
        |row| {
            Ok(HeadSeal {
                sealed_head: row.text(0)?,
                source_head: row.text(1)?,
                base_commit: row.text(2)?,
                tree: row.text(3)?,
                retires_head: row.opt_text(4)?,
            })
        },
    )
    .await
    .map_err(|error| format!("the sealed heads of `{branch}` are unreadable: {error}"))
}

pub async fn source_of(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> Result<Option<String>, String> {
    Ok(recorded(db, project_id, branch)
        .await?
        .into_iter()
        .find(|seal| seal.sealed_head == head)
        .map(|seal| seal.source_head))
}

pub fn is_retired(seals: &[HeadSeal], head: &str) -> bool {
    seals
        .iter()
        .any(|seal| seal.retires_head.as_deref() == Some(head))
}

pub async fn note_retire_error(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    sealed_head: &str,
    error: Option<&str>,
) -> Result<(), String> {
    db.execute(
        "UPDATE landing_head_seals SET retire_error = ?4
          WHERE project_id = ?1 AND branch = ?2 AND sealed_head = ?3
            AND retire_error IS NOT ?4",
        params![project_id, branch, sealed_head, error],
    )
    .await
    .map(drop)
    .map_err(|error| format!("why `{branch}` was not moved was not recorded: {error}"))
}

// WHY: a later replay rewrites the source head, but every head the branch takes still descends
// from the base the seal was cut on, so that base is what scopes the claim.
#[doc(hidden)]
pub async fn replaceable_seals(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<AcceptedAdvanceDrops>, String> {
    Ok(recorded(db, project_id, branch)
        .await?
        .into_iter()
        .map(|seal| AcceptedAdvanceDrops {
            head_after: seal.base_commit,
            dropped_commit_ids: vec![seal.sealed_head],
        })
        .collect())
}
