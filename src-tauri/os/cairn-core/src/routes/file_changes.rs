use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileChangeInput {
    pub path: String,
    pub previous_path: Option<String>,
    pub status: String,
    pub additions: i32,
    pub deletions: i32,
}

pub fn file_changes_from_patch(patch: &str) -> Vec<FileChangeInput> {
    cairn_core_base::jj::parse_git_diff(patch)
        .into_iter()
        .filter(|change| !change.path.is_empty())
        .map(|change| FileChangeInput {
            path: change.path,
            previous_path: change.previous_path,
            status: change.status,
            additions: change.additions,
            deletions: change.deletions,
        })
        .collect()
}

pub async fn record_file_changes(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    job_id: &str,
    changes: &[FileChangeInput],
) {
    if changes.is_empty() {
        return;
    }
    let rows: Vec<(String, FileChangeInput)> = changes
        .iter()
        .map(|change| (uuid::Uuid::new_v4().to_string(), change.clone()))
        .collect();
    let owned_job_id = job_id.to_string();
    let written = db
        .write(|conn| {
            let rows = rows.clone();
            let job_id = owned_job_id.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                for (id, change) in rows {
                    conn.execute(
                        "INSERT INTO file_changes (
                            id, job_id, file_path, status, additions, deletions,
                            previous_path, created_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        params![
                            id.as_str(),
                            job_id.as_str(),
                            change.path.as_str(),
                            change.status.as_str(),
                            change.additions,
                            change.deletions,
                            change.previous_path.as_deref(),
                            now
                        ],
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await;
    if let Err(error) = written {
        log::warn!(
            "Failed to record {} file change(s) for job {job_id}: {error}",
            changes.len()
        );
        return;
    }
    for (id, change) in rows {
        spawn_file_changed_mint(
            orch,
            db.clone(),
            RecordedFileChange {
                id,
                job_id: job_id.to_string(),
                path: change.path,
                previous_path: change.previous_path,
                status: change.status,
                additions: change.additions,
                deletions: change.deletions,
            },
        );
    }
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::file_changes_db_change_for_job(&db, job_id, "insert").await,
    );
}

/// One agent write the `file_changes` ledger just recorded.
pub struct RecordedFileChange {
    pub id: String,
    pub job_id: String,
    pub path: String,
    pub previous_path: Option<String>,
    pub status: String,
    pub additions: i32,
    pub deletions: i32,
}

/// Mint the `file_changed` fact for a recorded agent write. The job's project
/// and node are read inside the spawned task, so the write handler waits on
/// nothing. The writing job is the fact's actor, so its own standing triggers
/// never wake it.
pub fn spawn_file_changed_mint(
    orch: &Orchestrator,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    change: RecordedFileChange,
) {
    let task_orch = orch.clone();
    crate::routes::spawn_mint_deferred(orch, async move {
        let job_id = change.job_id.clone();
        let (project_id, project_key) = db
            .query_opt(
                "SELECT p.id, p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
                (job_id.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("file change {} names no job with a project", change.id))?;
        let node = cairn_core_base::jobs::queries::home_uri_for_job(&db, &job_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("job {job_id} has no home URI"))?;
        let summary = format!(
            "{} {} (+{} −{})",
            change.path, change.status, change.additions, change.deletions
        );
        let mut fields = std::collections::BTreeMap::from([
            ("project".to_string(), serde_json::json!(project_key)),
            ("path".to_string(), serde_json::json!(change.path)),
            ("status".to_string(), serde_json::json!(change.status)),
            ("node".to_string(), serde_json::json!(node)),
            ("additions".to_string(), serde_json::json!(change.additions)),
            ("deletions".to_string(), serde_json::json!(change.deletions)),
        ]);
        if let Some(previous) = &change.previous_path {
            fields.insert("previousPath".to_string(), serde_json::json!(previous));
        }
        Ok(crate::routes::MintOwned {
            fact: crate::routes::RouteFact {
                source: "file_changed".into(),
                identity: format!("file-change:{}", change.id),
                fields,
                origin: Some(crate::routes::installation_machine_origin(&task_orch)?),
                summary: Some(summary),
                route_provenance: None,
            },
            record_ref: format!("{node}/changed?glob={}", change.path),
            record_id: Some(change.id),
            project_id: Some(project_id),
            presence: None,
            actor_job_id: Some(job_id),
        })
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_patch_maps_to_one_change_per_path_with_its_status_and_counts() {
        let patch = "\
diff --git a/new.txt b/new.txt
new file mode 100644
index 0000000..5626abf
--- /dev/null
+++ b/new.txt
@@ -0,0 +1,2 @@
+one
+two
diff --git a/gone.txt b/gone.txt
deleted file mode 100644
index 5626abf..0000000
--- a/gone.txt
+++ /dev/null
@@ -1 +0,0 @@
-one
diff --git a/old.txt b/moved.txt
similarity index 80%
rename from old.txt
rename to moved.txt
index 1111111..2222222 100644
--- a/old.txt
+++ b/moved.txt
@@ -1,2 +1,2 @@
 keep
-before
+after
diff --git a/edit.txt b/edit.txt
index 3333333..4444444 100644
--- a/edit.txt
+++ b/edit.txt
@@ -1,2 +1,3 @@
 a
-b
+c
+d
";
        let change = |path: &str, previous: Option<&str>, status: &str, additions, deletions| {
            FileChangeInput {
                path: path.into(),
                previous_path: previous.map(str::to_owned),
                status: status.into(),
                additions,
                deletions,
            }
        };
        assert_eq!(
            file_changes_from_patch(patch),
            vec![
                change("new.txt", None, "added", 2, 0),
                change("gone.txt", None, "deleted", 0, 1),
                change("moved.txt", Some("old.txt"), "renamed", 1, 1),
                change("edit.txt", None, "modified", 2, 1),
            ]
        );
    }

    #[test]
    fn names_git_pads_or_quotes_keep_their_exact_path() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        let git = |args: &[&str]| {
            let output = crate::env::git()
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(["-c", "commit.gpgsign=false"])
                .args(args)
                .current_dir(repo)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };
        git(&["init", "-q", "-b", "main"]);
        std::fs::write(repo.join("notes.txt "), "one\n").unwrap();
        std::fs::write(repo.join("price€.txt"), "one\n").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-qm", "base"]);
        let base = git(&["rev-parse", "HEAD"]).trim().to_string();
        std::fs::write(repo.join("asset.bin "), [0u8, 1, 2, 0, 3]).unwrap();
        std::fs::write(repo.join("image data.bin"), [0u8, 4, 5, 0, 6]).unwrap();
        std::fs::write(repo.join("notes.txt "), "two\n").unwrap();
        std::fs::write(repo.join("price€.txt"), "two\n").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-qm", "names"]);
        let patch = git(&["diff", "--no-ext-diff", "--binary", &base, "HEAD"]);
        let change = |path: &str, status: &str, additions, deletions| FileChangeInput {
            path: path.into(),
            previous_path: None,
            status: status.into(),
            additions,
            deletions,
        };
        assert_eq!(
            file_changes_from_patch(&patch),
            vec![
                change("asset.bin ", "added", 0, 0),
                change("image data.bin", "added", 0, 0),
                change("notes.txt ", "modified", 1, 1),
                change("price€.txt", "modified", 1, 1),
            ],
            "{patch}"
        );
    }
}
