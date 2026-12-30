use cairn_core::internal::backends::codex::retention::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const NOW: i64 = 1_800_000_000;
const HOUR: i64 = 60 * 60;
const DAY: i64 = 24 * HOUR;

async fn session(db: &LocalDb, thread: &str, status: &str, reason: Option<&str>, closed: i64) {
    db.execute(
        "INSERT INTO sessions (id, chat_id, backend, status, terminal_reason, created_at,
                               updated_at, closed_at, backend_id)
             VALUES ('s-' || ?1, 'chat-1', 'codex', ?2, ?3, 1, ?4, ?5, ?1)",
        params![
            thread,
            status,
            reason,
            closed,
            (status == "closed").then_some(closed)
        ],
    )
    .await
    .unwrap();
}

async fn run(db: &LocalDb, thread: &str, status: &str) {
    db.execute(
        "INSERT INTO runs (id, chat_id, status, session_id, created_at, updated_at)
             VALUES ('r-' || ?1, 'chat-1', ?2, 's-' || ?1, 1, 1)",
        params![thread, status],
    )
    .await
    .unwrap();
}

async fn reopen(db: &LocalDb, thread: &str) {
    db.execute(
        "INSERT INTO sessions (id, chat_id, backend, status, created_at, updated_at, parent_session_id)
             VALUES ('successor-' || ?1, 'chat-1', 'codex', 'open', 1, 1, 's-' || ?1)",
        params![thread],
    )
    .await
    .unwrap();
}

fn rollout(home: &Path, thread: &str, age: i64) -> PathBuf {
    let directory = home.join("sessions/2026/03/25");
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join(format!("rollout-2026-03-25T17-55-27-{thread}.jsonl"));
    let header = serde_json::json!({"type": "session_meta", "payload": {"id": thread}});
    std::fs::write(&path, format!("{header}\n")).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs((NOW - age) as u64))
        .unwrap();
    path
}

#[tokio::test]
async fn a_plan_keeps_what_may_be_continued_whatever_its_age() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("codex-retention-plan").await);
    let home = tempfile::tempdir().unwrap();
    let old = NOW - 90 * DAY;
    for (thread, status, reason, closed) in [
        ("open", "open", None, old),
        ("failed", "failed", None, old),
        ("live", "closed", Some("issue_merged"), old),
        ("starting", "closed", Some("rotated_reseed"), old),
        ("exited", "closed", Some("rotated_reseed"), old),
        ("forking", "closed", Some("issue_merged"), old),
        ("grace", "closed", Some("issue_merged"), NOW - 23 * HOUR),
        ("merged", "closed", Some("issue_merged"), NOW - 25 * HOUR),
        ("rotated", "closed", Some("rotated_cache_expiry"), NOW - 60),
    ] {
        session(&db, thread, status, reason, closed).await;
        rollout(home.path(), thread, 90 * DAY);
    }
    for (thread, status) in [
        ("live", "live"),
        ("starting", "starting"),
        ("exited", "exited"),
    ] {
        run(&db, thread, status).await;
    }
    reopen(&db, "forking").await;

    let plan = plan_pass(std::slice::from_ref(&db), home.path().to_path_buf(), NOW)
        .await
        .unwrap();
    let mut deletable: Vec<_> = plan
        .candidates
        .iter()
        .map(|thread| thread.thread_id.as_str())
        .collect();
    deletable.sort();
    assert_eq!(deletable, ["exited", "merged", "rotated"]);
    let kept: Vec<_> = plan
        .kept
        .iter()
        .map(|(why, tally)| (*why, tally.count))
        .collect();
    assert_eq!(
        kept,
        [
            ("failed", 1),
            ("grace", 1),
            ("live_run", 2),
            ("open", 1),
            ("pending_fork", 1)
        ]
    );
}

#[cfg(unix)]
mod pass {
    use super::*;
    use cairn_models::session::codex::retention::RetentionStop;
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    const DELETING_APP_SERVER: &str = r#"#!/bin/sh
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*) printf '{"id":%s,"result":{}}\n' "$id" ;;
    *'"method":"thread/delete"'*)
      thread=$(printf '%s' "$line" | sed -n 's/.*"threadId":"\([^"]*\)".*/\1/p')
      if [ ! -d "$CODEX_HOME/archived_sessions" ]; then
        printf '{"id":%s,"error":{"code":-32603,"message":"failed to resolve archived sessions directory"}}\n' "$id"
      else
        rm -f "$CODEX_HOME"/sessions/*/*/*/*"$thread".jsonl
        printf '{"id":%s,"result":{}}\n' "$id"
      fi ;;
  esac
done
"#;

    fn scripted_codex(dir: &Path) -> String {
        let script = dir.join("codex");
        std::fs::write(&script, DELETING_APP_SERVER).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        script.to_string_lossy().into_owned()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_thread_reopened_after_the_plan_is_kept() {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("codex-retention-reopen").await);
        let (bin, home) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        for thread in ["finished", "reopened", "relaunched"] {
            session(&db, thread, "closed", Some("issue_merged"), NOW - 2 * DAY).await;
        }
        let finished = rollout(home.path(), "finished", 2 * DAY);
        let reopened = rollout(home.path(), "reopened", 2 * DAY);
        let relaunched = rollout(home.path(), "relaunched", 2 * DAY);

        let dbs = vec![db.clone()];
        let plan = plan_pass(&dbs, home.path().to_path_buf(), NOW)
            .await
            .unwrap();
        assert_eq!(plan.candidates.len(), 3);
        reopen(&db, "reopened").await;
        run(&db, "relaunched", "starting").await;

        let report = execute_pass(
            dbs,
            scripted_codex(bin.path()),
            plan,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        assert_eq!(report.stopped, None, "{report:?}");
        assert_eq!(
            (report.deleted, report.live_again, report.remaining),
            (1, 2, 0)
        );
        assert!(report.reclaimed_bytes > 0);
        assert!(!finished.exists() && reopened.exists() && relaunched.exists());
        let line = summary(&report);
        for part in [
            "kept none",
            "3 deletable",
            "issue_merged 3 (",
            "deleted 1",
            "live again 2",
        ] {
            assert!(line.contains(part), "{part}: {line}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_record_lost_after_the_plan_stops_the_pass() {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("codex-retention-lost").await);
        let (bin, home) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        session(&db, "finished", "closed", Some("rotated_reseed"), NOW - DAY).await;
        let finished = rollout(home.path(), "finished", DAY);
        let plan = plan_pass(std::slice::from_ref(&db), home.path().to_path_buf(), NOW)
            .await
            .unwrap();
        let unmigrated = Arc::new(
            LocalDb::open_unsynced_for_test(bin.path().join("unmigrated.db"))
                .await
                .unwrap(),
        );
        assert!(plan_pass(
            &[db.clone(), unmigrated.clone()],
            home.path().to_path_buf(),
            NOW
        )
        .await
        .is_err());

        let report = execute_pass(
            vec![db, unmigrated],
            scripted_codex(bin.path()),
            plan,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        assert!(
            matches!(report.stopped, Some(RetentionStop::Record(_))),
            "{report:?}"
        );
        assert_eq!((report.deleted, report.remaining), (0, 1));
        assert!(finished.exists());
    }
}
