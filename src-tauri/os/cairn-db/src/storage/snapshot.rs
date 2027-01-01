use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cairn_common::cow::{self, CowSupport};

use super::local_db::require_db_path;
use super::{db_set_paths, DbError, FoldDeferral, LocalDb, MaintenanceRead};

#[derive(Debug)]
pub struct SnapshotReport {
    pub files: Vec<(String, u64)>,
    pub lock_held: Duration,
    // WHY: hold this until `cow::split_clone` on the clone returns or the clone is deleted;
    // a fold of the live file before either pays for the split under the closed gate.
    pub deferral: FoldDeferral,
}

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("the volume cannot clone by copy-on-write: {0}")]
    Unsupported(String),
    #[error("the clone took {} ms, past its {} ms deadline", .elapsed.as_millis(), .deadline.as_millis())]
    DeadlineExceeded {
        elapsed: Duration,
        deadline: Duration,
    },
    #[error("the snapshot destination is not empty: {0}")]
    DestinationExists(String),
    #[error("cloning the database set failed: {0}")]
    Clone(String),
    #[error(transparent)]
    Db(#[from] DbError),
}

pub type CloneJob = (PathBuf, PathBuf);

impl LocalDb {
    pub async fn clone_snapshot(
        &self,
        dest: &Path,
        deadline: Duration,
    ) -> Result<SnapshotReport, SnapshotError> {
        self.clone_snapshot_using(dest, deadline, cow::probe_pair, clone_members)
            .await
    }

    pub(crate) async fn clone_snapshot_using<F>(
        &self,
        dest: &Path,
        deadline: Duration,
        probe: impl FnOnce(&Path, &Path) -> CowSupport,
        clone: F,
    ) -> Result<SnapshotReport, SnapshotError>
    where
        F: FnOnce(&[CloneJob]) -> Result<(), SnapshotError> + Send + 'static,
    {
        require_db_path(dest)?;
        let jobs: Vec<CloneJob> = db_set_paths(self.path())
            .into_iter()
            .zip(db_set_paths(dest))
            .collect();
        if let Some((_, taken)) = jobs.iter().find(|(_, to)| to.symlink_metadata().is_ok()) {
            return Err(SnapshotError::DestinationExists(
                taken.display().to_string(),
            ));
        }
        let source_dir = parent_dir(self.path());
        let dest_dir = parent_dir(dest);
        std::fs::create_dir_all(&dest_dir).map_err(|error| {
            SnapshotError::Clone(format!("create {}: {error}", dest_dir.display()))
        })?;
        if let CowSupport::Unsupported { filesystem, reason } = probe(&source_dir, &dest_dir) {
            return Err(SnapshotError::Unsupported(format!(
                "{reason} ({filesystem})"
            )));
        }

        let conn = self
            .connect_maintenance(MaintenanceRead::BackupSnapshot)
            .await?;
        conn.execute(self.concurrent_begin(), ())
            .await
            .map_err(DbError::from)?;
        let held = async {
            let mut rows = conn.query("SELECT count(*) FROM sqlite_master", ()).await?;
            while rows.next().await?.is_some() {}
            Ok::<(), DbError>(())
        }
        .await;
        let started = Instant::now();
        let cloned = match held {
            Ok(()) => {
                let members = jobs.clone();
                tokio::task::spawn_blocking(move || clone(&members))
                    .await
                    .unwrap_or_else(|panic| {
                        Err(SnapshotError::Clone(format!("the clone panicked: {panic}")))
                    })
            }
            Err(error) => Err(error.into()),
        };
        let lock_held = started.elapsed();
        // WHY: taken while the read still refuses folds, so none can land between the two.
        let deferral = self.defer_folds();
        let _ = conn.execute("ROLLBACK", ()).await;
        drop(conn);

        let outcome = cloned.and_then(|()| {
            if lock_held > deadline {
                Err(SnapshotError::DeadlineExceeded {
                    elapsed: lock_held,
                    deadline,
                })
            } else {
                Ok(())
            }
        });
        if let Err(error) = outcome {
            for (_, to) in &jobs {
                let _ = std::fs::remove_file(to);
            }
            return Err(error);
        }
        let files = jobs
            .iter()
            .filter_map(|(_, to)| {
                let size = std::fs::metadata(to).ok()?.len();
                Some((to.file_name()?.to_string_lossy().into_owned(), size))
            })
            .collect();
        Ok(SnapshotReport {
            files,
            lock_held,
            deferral,
        })
    }
}

fn parent_dir(path: &Path) -> PathBuf {
    path.parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .to_path_buf()
}

fn clone_members(jobs: &[CloneJob]) -> Result<(), SnapshotError> {
    for (from, to) in jobs {
        if !from.exists() {
            continue;
        }
        cow::clone_file(from, to).map_err(|error| SnapshotError::Clone(error.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    use std::sync::Arc;

    use super::*;
    use crate::storage::{DrainBudget, RowExt};

    const DEADLINE: Duration = Duration::from_secs(30);

    async fn source(dir: &Path) -> Arc<LocalDb> {
        let db = LocalDb::open_unsynced_for_test(dir.join("live.db"))
            .await
            .unwrap();
        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute(
                    "CREATE TABLE numbered(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)",
                    (),
                )
                .await?;
                conn.execute(
                    "CREATE TABLE noise(id INTEGER PRIMARY KEY, payload TEXT NOT NULL)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        Arc::new(db)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn clones_taken_under_concurrent_writes_and_checkpoints_are_committed_prefixes() {
        let temp = tempfile::tempdir().unwrap();
        if !cow::probe(temp.path()).is_supported() {
            eprintln!("skipping: {:?}", cow::probe(temp.path()));
            return;
        }
        let db = source(temp.path()).await;
        // WHY: on a loaded machine these writers can outrun the folds past the size that ends a
        // deferral early, which is not what this test is about.
        db.set_fold_required_at_for_test(u64::MAX);
        let stop = Arc::new(AtomicBool::new(false));
        let committed = Arc::new(AtomicI64::new(0));
        let numbered = {
            let (db, stop, committed) = (db.clone(), stop.clone(), committed.clone());
            tokio::spawn(async move {
                let payload = "n".repeat(512);
                let mut next = 1i64;
                while !stop.load(Ordering::Relaxed) {
                    db.execute(
                        "INSERT INTO numbered(id, payload) VALUES (?1, ?2)",
                        (next, payload.as_str()),
                    )
                    .await
                    .unwrap();
                    committed.store(next, Ordering::SeqCst);
                    next += 1;
                }
            })
        };
        let noise = {
            let (db, stop) = (db.clone(), stop.clone());
            tokio::spawn(async move {
                let payload = "x".repeat(4096);
                while !stop.load(Ordering::Relaxed) {
                    let _ = db
                        .execute(
                            "INSERT INTO noise(payload) VALUES (?1)",
                            (payload.as_str(),),
                        )
                        .await;
                }
            })
        };
        let checkpointer = {
            let (db, stop) = (db.clone(), stop.clone());
            tokio::spawn(async move {
                let mut folded = 0;
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    let pass = db
                        .checkpoint(
                            1,
                            Duration::ZERO,
                            DrainBudget::fixed(Duration::from_millis(100)),
                        )
                        .await
                        .unwrap();
                    folded += usize::from(pass.succeeded());
                }
                folded
            })
        };

        let mut prefixes = Vec::new();
        let mut logged = 0;
        for round in 0..20 {
            while committed.load(Ordering::SeqCst) < (round + 1) * 25 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let dest = temp.path().join(format!("clone-{round}")).join("snap.db");
            let probe_db = db.clone();
            let probe_hold = round == 0;
            let runtime = tokio::runtime::Handle::current();
            let report = db
                .clone_snapshot_using(&dest, DEADLINE, cow::probe_pair, move |jobs| {
                    if probe_hold {
                        let pass = runtime
                            .block_on(probe_db.checkpoint(
                                1,
                                Duration::ZERO,
                                DrainBudget::fixed(Duration::from_millis(100)),
                            ))
                            .unwrap();
                        assert_eq!(
                            pass.maintenance_read,
                            Some(MaintenanceRead::BackupSnapshot),
                            "{pass}"
                        );
                        assert!(!pass.succeeded(), "{pass}");
                        let raw = runtime
                            .block_on(probe_db.consume_query("PRAGMA wal_checkpoint(TRUNCATE)"));
                        assert!(raw.is_err(), "a TRUNCATE checkpointed under a held capture");
                    }
                    clone_members(jobs)
                })
                .await
                .unwrap();
            assert!(report.lock_held < DEADLINE);
            assert_eq!(
                db.maintenance_read_open(),
                Some(MaintenanceRead::SnapshotSplit),
                "folds stay deferred once the capture's own read has ended"
            );
            drop(report.deferral);
            if report
                .files
                .iter()
                .any(|(name, size)| name.ends_with("-log") && *size > 0)
            {
                logged += 1;
            }
            let clone = LocalDb::open_unsynced_for_test(&dest).await.unwrap();
            let check = clone
                .query_all("PRAGMA quick_check", (), |row| row.text(0))
                .await
                .unwrap();
            assert_eq!(check, vec!["ok".to_string()], "round {round}");
            let ids = clone
                .query_all("SELECT id FROM numbered ORDER BY id", (), |row| row.i64(0))
                .await
                .unwrap();
            let expected: Vec<i64> = (1..=ids.len() as i64).collect();
            assert_eq!(ids, expected, "round {round}: not a gap-free prefix");
            assert!(
                !ids.is_empty(),
                "round {round}: the clone lost committed rows"
            );
            prefixes.push(ids.len());
            drop(clone);
        }
        stop.store(true, Ordering::Relaxed);
        numbered.await.unwrap();
        noise.await.unwrap();
        let folded = checkpointer.await.unwrap();
        assert!(
            prefixes.windows(2).all(|pair| pair[0] <= pair[1]),
            "{prefixes:?}"
        );
        assert!(folded > 0, "no checkpoint ran between captures");
        assert!(logged > 0, "no capture carried a live -log to recover");
    }

    #[tokio::test]
    async fn an_unsupported_volume_refuses_the_capture_and_leaves_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let db = source(temp.path()).await;
        db.execute("INSERT INTO numbered(id, payload) VALUES (1, 'a')", ())
            .await
            .unwrap();
        let dest_dir = temp.path().join("snap");
        let dest = dest_dir.join("snap.db");
        let error = db
            .clone_snapshot_using(
                &dest,
                DEADLINE,
                |_, _| CowSupport::Unsupported {
                    filesystem: "ext4".into(),
                    reason: "build volume does not support copy-on-write clones".into(),
                },
                |_| panic!("must not clone"),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, SnapshotError::Unsupported(_)), "{error}");
        for member in db_set_paths(&dest) {
            assert!(!member.exists(), "{}", member.display());
        }
        assert_eq!(db.maintenance_read_open(), None);

        let error = db
            .clone_snapshot_using(
                &dest,
                DEADLINE,
                |_, _| CowSupport::Supported {
                    filesystem: "apfs".into(),
                },
                |jobs| {
                    std::fs::write(&jobs[0].1, b"partial").unwrap();
                    Err(SnapshotError::Clone("injected".into()))
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(error, SnapshotError::Clone(_)), "{error}");
        for member in db_set_paths(&dest) {
            assert!(!member.exists(), "{}", member.display());
        }
        assert_eq!(db.maintenance_read_open(), None);
    }
}
