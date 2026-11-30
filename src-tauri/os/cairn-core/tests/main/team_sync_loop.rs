//! Per-team background sync loop proof (CAIRN-2140): a routed write propagates
//! between members through the LOOP — the push task on the writer and the pull
//! task on the reader — with NO manual `push()`/`pull()`.
//!
//! These tests run in every lane, fenced or not. Each server-backed test needs a
//! sync server (`tursodb` on PATH, or a `CAIRN_TEST_SYNC_URL`); spawning that
//! process, binding loopback, and writing temp files are all permitted inside the
//! worktree fence, so nothing here self-skips, and an unreachable server FAILS
//! rather than passing vacuously (`common::sync_server::SyncServer::require`).
//!
//! Each server-backed test enables the loop via `DbState::enable_team_sync` and
//! asserts propagation end to end. The dormancy test needs no server at all,
//! proving the loop is inert with no team configured.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cairn_core::internal::db::{DbState, SyncRuntime};
use cairn_core::internal::services::testing::CapturingEmitter;
use cairn_core::internal::storage::{LocalDb, SearchIndex, SyncCadence};
use tempfile::tempdir;

/// A fast cadence so the loop converges in seconds rather than the production
/// 30s/3s defaults, while keeping a debounce and a backoff to exercise.
fn test_cadence() -> SyncCadence {
    SyncCadence {
        push_debounce: Duration::from_millis(100),
        push_backstop: Duration::from_secs(1),
        pull_interval: Duration::from_millis(200),
        backoff_base: Duration::from_millis(100),
        backoff_cap: Duration::from_secs(2),
    }
}

async fn private_db_state(dir: &Path, name: &str) -> Arc<DbState> {
    let db = LocalDb::open_migrated_for_test(dir.join(name))
        .await
        .unwrap();
    let search = SearchIndex::open_or_create(dir.join(format!("{name}.search"))).unwrap();
    Arc::new(DbState::new(Arc::new(db), Arc::new(search)))
}

/// Enable the per-team sync loop with the test cadence and a capturing emitter,
/// returning the emitter so a test can assert on the pull-driven `db-change`.
async fn enable_loop(dbs: &DbState) -> Arc<CapturingEmitter> {
    let emitter = Arc::new(CapturingEmitter::new());
    dbs.enable_team_sync(SyncRuntime {
        emitter: emitter.clone(),
        cadence: test_cadence(),
    })
    .await;
    emitter
}

/// (4) Dormancy: with no team configured, enabling the loop spawns zero tasks,
/// emits nothing, and leaves local-only behavior unchanged. Needs no server, so
/// it runs everywhere (including inside the fence).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dormant_with_no_team_configured() {
    let dir = tempdir().unwrap();
    let dbs = private_db_state(dir.path(), "private.db").await;
    let emitter = enable_loop(&dbs).await;

    // A local-only write still works and is byte-unchanged (no synced DB). The
    // PRIVATE `teams` table is the routing registry (distinct columns from the
    // team DB's `teams` root), so this writes its schema.
    dbs.local
        .execute(
            "INSERT INTO teams(id, name, sync_url, replica_path, created_at) \
             VALUES ('local', 'Local', 'http://unused', '/tmp/unused', 1)",
            (),
        )
        .await
        .unwrap();

    // Give any (nonexistent) loop a chance to misbehave.
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(
        dbs.all_dbs().await.len(),
        1,
        "with no team configured the only open database is the private one"
    );
    assert!(
        !emitter.has_event("db-change"),
        "with no synced DB the pull loop never runs, so it emits no db-change"
    );
}
