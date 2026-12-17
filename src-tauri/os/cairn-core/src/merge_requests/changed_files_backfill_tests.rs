use super::*;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .args(["-c", "user.email=a@b", "-c", "user.name=a"])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

/// A repository whose tip modifies one file, adds one in a subdirectory and
/// deletes one: three changed paths against its parent, with an untouched
/// subtree beside them.
fn repository() -> (tempfile::TempDir, String) {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    git(dir, &["init", "-q", "-b", "main"]);
    std::fs::create_dir_all(dir.join("kept")).unwrap();
    std::fs::write(dir.join("kept/same.txt"), "same\n").unwrap();
    std::fs::write(dir.join("a.txt"), "a\n").unwrap();
    std::fs::write(dir.join("b.txt"), "b\n").unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", "base"]);
    std::fs::write(dir.join("a.txt"), "a changed\n").unwrap();
    std::fs::remove_file(dir.join("b.txt")).unwrap();
    std::fs::create_dir_all(dir.join("new")).unwrap();
    std::fs::write(dir.join("new/c.txt"), "c\n").unwrap();
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", "merged"]);
    let tip = git(dir, &["rev-parse", "HEAD"]);
    (temp, tip)
}

async fn changed_files(db: &LocalDb, id: &str) -> Option<i64> {
    db.query_one(
        "SELECT changed_files FROM merge_requests WHERE id = ?1",
        (id.to_string(),),
        |row| row.opt_i64(0),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn fills_merged_rows_from_the_first_parent_once_and_leaves_the_unreadable_unknown() {
    let (repo, tip) = repository();
    let db = cairn_core_base::storage::migrated_test_db("changed-files-backfill.db").await;
    db.execute_script(format!(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','proj','{repo}',1,1);
         INSERT INTO merge_requests(id,job_id,project_id,title,source_branch,target_branch,status,
             opened_at,updated_at,merged_commit,changed_files)
           VALUES
           ('merged','j1','p','Merged','a','main','merged',1,1,'{tip}',NULL),
           ('missing','j2','p','Missing commit','b','main','merged',1,1,'{absent}',NULL),
           ('counted','j3','p','Counted by GitHub','c','main','merged',1,1,'{tip}',7),
           ('open','j4','p','Open','d','main','open',1,1,NULL,NULL);",
        repo = repo.path().display(),
        absent = "f".repeat(40),
    ))
    .await
    .unwrap();

    let report = run_changed_files_backfill(&db).await.unwrap();
    assert_eq!(
        report,
        ChangedFilesBackfillReport {
            filled: 1,
            unreadable: 1,
            completed: true
        }
    );
    assert_eq!(changed_files(&db, "merged").await, Some(3));
    assert_eq!(
        changed_files(&db, "missing").await,
        None,
        "unknown, not zero"
    );
    assert_eq!(
        changed_files(&db, "counted").await,
        Some(7),
        "GitHub's count stands"
    );
    assert_eq!(changed_files(&db, "open").await, None);

    // Done is done: a later boot selects nothing, even a row emptied since.
    db.execute(
        "UPDATE merge_requests SET changed_files = NULL WHERE id = 'merged'",
        (),
    )
    .await
    .unwrap();
    let again = run_changed_files_backfill(&db).await.unwrap();
    assert_eq!(
        again,
        ChangedFilesBackfillReport {
            filled: 0,
            unreadable: 0,
            completed: true
        }
    );
    assert_eq!(changed_files(&db, "merged").await, None);
}
