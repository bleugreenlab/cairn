use cairn_core::internal::orchestrator::landing::file_history::*;
use cairn_core_base::storage::RowExt;
use std::path::Path;

mod tests {
    use super::*;
    use cairn_core_base::merge_requests::testing::merge_journal_test_db;

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = cairn_core::internal::env::git()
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
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    #[tokio::test]
    async fn a_landed_range_is_captured_after_the_landing_retired_the_branch() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        git(repo, &["init", "-q", "-b", "main"]);
        std::fs::write(repo.join("a.txt"), "one\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-qm", "base"]);
        let base = git(repo, &["rev-parse", "HEAD"]);
        git(repo, &["checkout", "-qb", "feature"]);
        std::fs::write(repo.join("a.txt"), "two\n").unwrap();
        std::fs::write(repo.join("logo.bin"), [0u8, 1, 2, 0, 3]).unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-qm", "feature"]);
        let tip = git(repo, &["rev-parse", "HEAD"]);
        git(repo, &["checkout", "-q", "main"]);
        git(repo, &["merge", "-q", "--ff-only", "feature"]);
        git(repo, &["branch", "-qD", "feature"]);

        let files = render_landed_rows(repo, &base, &tip).unwrap();
        let db = merge_journal_test_db().await;
        db.execute(
            "INSERT INTO jobs (id, project_id, status, created_at, updated_at)
             VALUES ('job', 'project', 'complete', 1, 1)",
            (),
        )
        .await
        .unwrap();
        for id in ["write-1", "write-2"] {
            db.execute(
                "INSERT INTO file_changes (id, job_id, file_path, status, additions, deletions, created_at)
                 VALUES (?1, 'job', 'a.txt', 'modified', 5, 3, 1)",
                (id,),
            )
            .await
            .unwrap();
        }
        store_file_changes_for_test(&db, "job", &files)
            .await
            .unwrap();
        store_file_changes_for_test(&db, "job", &files)
            .await
            .unwrap();

        let rows = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT file_path, status, additions, deletions, created_at = 1
                             FROM file_changes WHERE job_id = 'job' ORDER BY file_path",
                            (),
                        )
                        .await?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next().await? {
                        out.push((
                            row.text(0)?,
                            row.text(1)?,
                            row.opt_i64(2)?,
                            row.opt_i64(3)?,
                            row.i64(4)? == 1,
                        ));
                    }
                    Ok(out)
                })
            })
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("a.txt".into(), "modified".into(), Some(1), Some(1), true),
                ("logo.bin".into(), "added".into(), None, None, false),
            ],
            "one row per path replacing every earlier row for it and keeping when it was first \
             recorded, and a binary file carries no line counts"
        );
    }
}
