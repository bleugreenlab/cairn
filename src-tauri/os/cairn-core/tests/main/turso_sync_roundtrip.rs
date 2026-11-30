//! Turso Sync round-trip proof: a write on one replica, pushed to a local sync
//! server, becomes visible on a second replica after it bootstraps and pulls.
//!
//! This is the proof obligation for the multi-database storage foundation
//! (CAIRN-2126): it exercises `LocalDb::open_synced` + `push`/`pull` end to end
//! against a real sync server.
//!
//! These tests run in every lane, fenced or not. Each needs a sync server:
//! `CAIRN_TEST_SYNC_URL` is honored first, otherwise a `tursodb --sync-server`
//! subprocess is spawned from PATH. Spawning that process, binding loopback, and
//! writing temp files are all permitted inside the worktree fence, so nothing
//! here self-skips, and an unreachable server FAILS rather than passing vacuously
//! (`common::sync_server::SyncServer::require`).
//!
//! That distinction is load-bearing: while this suite self-skipped under the
//! fence, its green hid a whole class of FK failures in the routed-create tests
//! until someone ran it unfenced by hand (CAIRN-2170, CAIRN-3164).

use std::path::Path;

use crate::common::sync_server::SyncServer;

use cairn_core::internal::storage::LocalDb;
use tempfile::tempdir;

const PROBE_SCHEMA: &str = "
    CREATE TABLE sync_probe (
        id TEXT PRIMARY KEY NOT NULL,
        val TEXT NOT NULL
    );
";

async fn open_replica(path: &Path, url: &str) -> LocalDb {
    LocalDb::open_synced(path, url, None)
        .await
        .expect("open synced replica")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn turso_sync_write_push_pull_read_roundtrip() {
    let Some(server) = SyncServer::require("turso_sync_write_push_pull_read_roundtrip") else {
        return;
    };
    let url = server.url();

    let dir = tempdir().unwrap();
    let path_a = dir.path().join("replica-a.db");
    let path_b = dir.path().join("replica-b.db");

    // Replica A establishes the schema, writes a row, and pushes it.
    let a = open_replica(&path_a, url).await;
    a.execute_batch(PROBE_SCHEMA).await.unwrap();
    a.execute(
        "INSERT INTO sync_probe(id, val) VALUES (?1, ?2)",
        ("r1", "one"),
    )
    .await
    .unwrap();
    a.push().await.unwrap();

    // Replica B bootstraps from the server (schema + data) and sees the row.
    let b = open_replica(&path_b, url).await;
    let seen = b
        .query_text("SELECT val FROM sync_probe WHERE id = ?1", ("r1",))
        .await
        .unwrap();
    assert_eq!(
        seen.as_deref(),
        Some("one"),
        "replica B should bootstrap the row replica A pushed"
    );

    // A writes a second row and pushes; B pulls and converges on it.
    a.execute(
        "INSERT INTO sync_probe(id, val) VALUES (?1, ?2)",
        ("r2", "two"),
    )
    .await
    .unwrap();
    a.push().await.unwrap();

    let changed = b.pull().await.unwrap();
    assert!(changed, "replica B.pull() should report applied changes");
    let seen2 = b
        .query_text("SELECT val FROM sync_probe WHERE id = ?1", ("r2",))
        .await
        .unwrap();
    assert_eq!(
        seen2.as_deref(),
        Some("two"),
        "replica B should see A's second pushed row after pull"
    );
}
