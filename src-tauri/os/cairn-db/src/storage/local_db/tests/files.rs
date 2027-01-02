use tempfile::tempdir;
use turso::Builder;

use super::super::files::{db_set_paths, move_db_set};
use super::super::LocalDb;

#[tokio::test]
async fn db_set_paths_names_the_log_turso_writes_whatever_the_path() {
    let dir = tempdir().unwrap();
    for name in ["cairn.db.probe", "extensionless"] {
        let path = dir.path().join(name);
        let database = Builder::new_local(&path.to_string_lossy())
            .build()
            .await
            .unwrap();
        let conn = database.connect().unwrap();
        let mut rows = conn
            .query("PRAGMA journal_mode = 'mvcc'", ())
            .await
            .unwrap();
        while rows.next().await.unwrap().is_some() {}
        drop(rows);
        conn.execute("CREATE TABLE t (x INTEGER)", ())
            .await
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)", ()).await.unwrap();

        let [_, _, log] = db_set_paths(&path);
        let bytes = std::fs::metadata(&log).map(|meta| meta.len()).unwrap_or(0);
        assert!(
            bytes > 0,
            "{name}: the committed log is not at {}",
            log.display()
        );
    }
}

#[tokio::test]
async fn open_refuses_a_path_that_does_not_end_in_db() {
    let dir = tempdir().unwrap();
    for name in ["cairn.db.vacuum-staged", "db"] {
        LocalDb::open(dir.path().join(name))
            .await
            .err()
            .unwrap_or_else(|| panic!("{name} opened"));
    }
    assert_eq!(
        std::fs::read_dir(dir.path()).unwrap().count(),
        0,
        "a refused open left files behind"
    );
    LocalDb::open(":memory:").await.unwrap();
}

#[tokio::test]
async fn a_local_db_reports_the_log_its_commits_land_in() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("live.turso.db");
    let db = LocalDb::open(&path).await.unwrap();
    db.execute_batch("CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1)")
        .await
        .unwrap();

    let [_, _, log] = db_set_paths(&path);
    assert_eq!(log, dir.path().join("live.turso.db-log"));
    assert!(db.logical_log_bytes() > 0);
    assert_eq!(
        db.logical_log_bytes(),
        std::fs::metadata(&log).unwrap().len()
    );
}

#[test]
fn move_db_set_relocates_every_present_member_and_leaves_backup_intact() {
    let dir = tempdir().unwrap();
    let live = dir.path().join("live.turso.db");
    let staged = dir.path().join("staged.turso.db");
    let backup = dir.path().join("live.turso.vacuum-backup.db");

    std::fs::write(&live, b"live-db").unwrap();
    std::fs::write(dir.path().join("live.turso.db-wal"), b"live-wal").unwrap();
    std::fs::write(dir.path().join("live.turso.db-log"), b"live-log").unwrap();
    std::fs::write(&staged, b"staged-db").unwrap();
    std::fs::write(dir.path().join("staged.turso.db-wal"), b"staged-wal").unwrap();

    move_db_set(&live, &backup).unwrap();
    assert!(!live.exists());
    assert_eq!(std::fs::read(&backup).unwrap(), b"live-db");
    assert_eq!(
        std::fs::read(dir.path().join("live.turso.vacuum-backup.db-wal")).unwrap(),
        b"live-wal"
    );
    assert_eq!(
        std::fs::read(dir.path().join("live.turso.vacuum-backup.db-log")).unwrap(),
        b"live-log"
    );

    move_db_set(&staged, &live).unwrap();
    assert_eq!(std::fs::read(&live).unwrap(), b"staged-db");
    assert_eq!(
        std::fs::read(dir.path().join("live.turso.db-wal")).unwrap(),
        b"staged-wal"
    );
    assert!(!dir.path().join("live.turso.db-log").exists());

    assert!(backup.exists());
}

#[test]
fn move_db_set_refuses_to_clobber_existing_destination() {
    let dir = tempdir().unwrap();
    let from = dir.path().join("from.turso.db");
    let to = dir.path().join("to.turso.db");
    std::fs::write(&from, b"from").unwrap();
    std::fs::write(&to, b"to").unwrap();

    let err = move_db_set(&from, &to).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&from).unwrap(), b"from");
    assert_eq!(std::fs::read(&to).unwrap(), b"to");
}
