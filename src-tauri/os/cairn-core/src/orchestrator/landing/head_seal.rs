use cairn_core_base::jj::AcceptedAdvanceDrops;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

const SEALS_KEPT_PER_BRANCH: i64 = 8;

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
pub(crate) async fn replaceable_seals(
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

#[cfg(test)]
mod tests {
    use super::*;

    fn seal(sealed: &str) -> HeadSeal {
        HeadSeal {
            sealed_head: sealed.to_string(),
            source_head: "source".to_string(),
            base_commit: "base".to_string(),
            tree: "tree".to_string(),
            retires_head: None,
        }
    }

    #[tokio::test]
    async fn a_sealed_head_reads_back_as_its_source_on_its_own_branch_only() {
        let db = cairn_db::storage::migrated_test_db("head-seals").await;
        db.execute(cairn_db::storage::TEST_PROJECT_SQL, ())
            .await
            .unwrap();
        let project = db
            .query_opt_text("SELECT id FROM projects LIMIT 1", ())
            .await
            .unwrap()
            .unwrap();
        for n in 0..SEALS_KEPT_PER_BRANCH + 2 {
            let retiring = HeadSeal {
                retires_head: Some(format!("lost{n}")),
                ..seal(&format!("r{n}"))
            };
            record(&db, &project, "agent/retired", &retiring)
                .await
                .unwrap();
            record(&db, &project, "agent/retired", &seal(&format!("s{n}")))
                .await
                .unwrap();
            record(&db, &project, "agent/a", &seal(&format!("s{n}")))
                .await
                .unwrap();
        }
        record(&db, &project, "agent/a", &seal("s9")).await.unwrap();

        let read = |branch: &'static str, head: &'static str| {
            let (db, project) = (&db, &project);
            async move { source_of(db, project, branch, head).await.unwrap() }
        };
        assert_eq!(read("agent/a", "s9").await.as_deref(), Some("source"));
        assert_eq!(read("agent/b", "s9").await, None);
        assert_eq!(
            read("agent/a", "s0").await,
            None,
            "the oldest seals are pruned"
        );
        assert_eq!(
            recorded(&db, &project, "agent/a").await.unwrap().len() as i64,
            SEALS_KEPT_PER_BRANCH
        );
        let retired = recorded(&db, &project, "agent/retired").await.unwrap();
        for n in 0..SEALS_KEPT_PER_BRANCH + 2 {
            assert!(is_retired(&retired, &format!("lost{n}")), "{n} is kept");
        }
        assert_eq!(retired.len() as i64, 2 * SEALS_KEPT_PER_BRANCH + 2);
        let claims = replaceable_seals(&db, &project, "agent/a").await.unwrap();
        assert_eq!(claims[0].head_after, "base");
        assert_eq!(claims[0].dropped_commit_ids, ["s9"]);
    }
}
