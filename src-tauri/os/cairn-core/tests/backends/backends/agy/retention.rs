use std::collections::HashSet;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_core::internal::backends::agy::retention::*;
use cairn_core_base::storage::{migrated_test_db, LocalDb};
use cairn_db::turso::params;
use tokio::sync::{Notify, OwnedRwLockReadGuard, RwLock};

const NOW: i64 = 1_800_000_000;
const HOUR: i64 = 60 * 60;
const DAY: i64 = 24 * HOUR;

const CLEAN: &str = r#"[ "$1 $2 $3" = "conversations clean --yes" ] || exit 64
shift 3
echo "$#" >> "$HOME/calls"
[ ! -f "$HOME/hang" ] || exec sleep 30
dir="$HOME/.gemini/antigravity-cli/conversations"
for id; do
  if [ ! -f "$dir/$id.db" ] || grep -q UNKNOWN "$dir/$id.db"; then
    echo "Error: conversation \"$id\" not found" >&2
    exit 1
  fi
done
for id; do
  grep -q OPEN_ELSEWHERE "$dir/$id.db" || rm -f "$dir/$id.db" "$dir/$id.db-wal" "$dir/$id.db-shm"
done
"#;

fn id(n: usize) -> String {
    format!("{n:08x}-0000-4000-8000-000000000000")
}

fn state(home: &Path) -> PathBuf {
    home.join(".gemini/antigravity-cli")
}

fn brain(home: &Path, id: &str) -> PathBuf {
    state(home).join("brain").join(id)
}

fn written(path: &Path, contents: &str, at: i64) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_secs(at as u64))
        .unwrap();
}

fn conversation(home: &Path, id: &str, contents: &str, at: i64) {
    written(&conversation_database(home, id), contents, at);
    written(
        &state(home).join(format!("conversations/{id}.db-shm")),
        "touched by any agy that starts",
        NOW,
    );
    written(&brain(home, id).join("scratch/note.txt"), "a note", NOW);
}

async fn session(db: &LocalDb, id: &str, status: &str, reason: Option<&str>, closed: i64) {
    db.execute(
        "INSERT INTO sessions (id, chat_id, backend, status, terminal_reason, created_at,
                               updated_at, closed_at, backend_id)
             VALUES ('s-' || ?1, 'chat-1', 'agy', ?2, ?3, 1, 1, ?4, ?1)",
        params![id, status, reason, (status == "closed").then_some(closed)],
    )
    .await
    .unwrap();
}

async fn reopen(db: &LocalDb, id: &str) {
    db.execute(
        "INSERT INTO sessions (id, chat_id, backend, status, created_at, updated_at, parent_session_id)
             VALUES ('successor-' || ?1, 'chat-1', 'agy', 'open', 1, 1, 's-' || ?1)",
        params![id],
    )
    .await
    .unwrap();
}

struct Fixture {
    db: Arc<LocalDb>,
    home: tempfile::TempDir,
    agy: String,
    deletions: RwLock<()>,
    in_use: HashSet<String>,
    isolated: bool,
}

impl Fixture {
    async fn new(name: &str) -> Self {
        let home = tempfile::tempdir().unwrap();
        let agy = home.path().join("agy");
        std::fs::write(&agy, format!("#!/bin/sh\n{CLEAN}")).unwrap();
        std::fs::set_permissions(&agy, std::fs::Permissions::from_mode(0o755)).unwrap();
        Self {
            db: Arc::new(migrated_test_db(name).await),
            agy: agy.to_string_lossy().into_owned(),
            home,
            deletions: RwLock::new(()),
            in_use: HashSet::new(),
            isolated: false,
        }
    }

    async fn finished(&self, id: &str, contents: &str) {
        session(
            &self.db,
            id,
            "closed",
            Some("rotated_reseed"),
            NOW - 2 * DAY,
        )
        .await;
        conversation(self.home.path(), id, contents, NOW - 2 * DAY);
    }

    fn kept(&self, id: &str) -> bool {
        let (database, brain) = (
            conversation_database(self.home.path(), id).exists(),
            brain(self.home.path(), id).exists(),
        );
        assert_eq!(database, brain, "{id} was left in parts");
        database
    }

    fn commands(&self) -> usize {
        std::fs::read_to_string(self.home.path().join("calls"))
            .map_or(0, |calls| calls.lines().count())
    }

    async fn run_leased(
        &self,
        lease: &(dyn Fn() -> Result<Option<OwnedRwLockReadGuard<()>>, String> + Send + Sync),
        clean_timeout: Duration,
        budget: Duration,
    ) -> Report {
        run(
            &Pass {
                dbs: std::slice::from_ref(&self.db),
                agy: &self.agy,
                home: self.home.path(),
                isolated: self.isolated,
                now: NOW,
                budget,
                clean_timeout,
                deletions: &self.deletions,
                in_use: &|| self.in_use.clone(),
                lease,
            },
            scan(self.home.path()).unwrap(),
        )
        .await
    }

    async fn run(&self) -> Report {
        self.run_leased(&|| Ok(None), CLEAN_TIMEOUT, PASS_BUDGET)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_keeps_what_may_be_continued_and_retires_the_rest() {
    for isolated in [false, true] {
        let mut fixture = Fixture::new("agy-retention-classes").await;
        fixture.isolated = isolated;
        let (db, home) = (fixture.db.clone(), fixture.home.path().to_path_buf());
        let old = NOW - 90 * DAY;
        for (n, status, reason, closed) in [
            (1, "open", None, old),
            (2, "failed", None, old),
            (3, "closed", Some("issue_merged"), old),
            (4, "closed", Some("issue_merged"), old),
            (5, "closed", Some("issue_merged"), NOW - 23 * HOUR),
            (6, "closed", Some("rotated_reseed"), old),
            (10, "closed", Some("issue_merged"), NOW - 25 * HOUR),
            (11, "closed", Some("rotated_cache_expiry"), NOW - 60),
        ] {
            session(&db, &id(n), status, reason, closed).await;
            conversation(&home, &id(n), "history", old);
        }
        db.execute(
            "INSERT INTO runs (id, chat_id, status, session_id, created_at, updated_at)
                 VALUES ('r', 'chat-1', 'live', 's-' || ?1, 1, 1)",
            params![id(3)],
        )
        .await
        .unwrap();
        reopen(&db, &id(4)).await;
        fixture.in_use.insert(id(6));
        conversation(&home, &id(7), "no session", NOW - 7 * DAY + HOUR);
        conversation(&home, &id(12), "no session", NOW - 7 * DAY - HOUR);
        written(&state(&home).join("conversations/notes.db"), "", old);

        let report = fixture.run().await;
        assert_eq!(report.stopped, None, "{report:?}");
        for n in 1..=7 {
            assert!(fixture.kept(&id(n)), "{n} was deleted");
        }
        for n in 10..=12 {
            assert!(!fixture.kept(&id(n)), "{n} was kept");
        }
        assert!(state(&home).join("conversations/notes.db").exists());
        let kept: Vec<_> = report
            .kept
            .iter()
            .map(|(why, tally)| (*why, tally.count))
            .collect();
        assert_eq!(
            kept,
            [
                ("failed", 1),
                ("grace", 1),
                ("live_run", 1),
                ("open", 1),
                ("pending_fork", 1),
                ("recent_orphan", 1)
            ]
        );
        assert_eq!((report.deleted.count, report.in_use), (3, 1));
        assert_eq!(fixture.commands(), 1);
        let line = summary("agy-home", &report, Default::default());
        for part in ["grace 1 (", "4 deletable", "deleted 3 (", "in use 1"] {
            assert!(line.contains(part), "{part}: {line}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_changed_since_the_plan_is_kept() {
    let fixture = Fixture::new("agy-retention-reopen").await;
    for n in 1..=3 {
        fixture.finished(&id(n), "history").await;
    }
    let planned = Notify::new();
    let resuming = fixture.deletions.read().await;
    let lease = || {
        planned.notify_one();
        Ok(None)
    };
    let pass = fixture.run_leased(&lease, CLEAN_TIMEOUT, PASS_BUDGET);
    let changes = async {
        planned.notified().await;
        reopen(&fixture.db, &id(1)).await;
        written(
            &state(fixture.home.path()).join(format!("conversations/{}.db-wal", id(2))),
            "a new turn",
            NOW,
        );
        drop(resuming);
    };
    let (report, ()) = tokio::join!(pass, changes);

    assert_eq!(
        (
            report.deleted.count,
            report.live_again,
            report.changed_since_scan
        ),
        (1, 1, 1),
        "{report:?}"
    );
    assert!(fixture.kept(&id(1)) && fixture.kept(&id(2)) && !fixture.kept(&id(3)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_id_agy_refuses_costs_only_itself() {
    let fixture = Fixture::new("agy-retention-refusal").await;
    let total = BATCH + 5;
    for n in 0..total {
        let contents = match n {
            7 => "UNKNOWN",
            9 => "OPEN_ELSEWHERE",
            _ => "history",
        };
        fixture.finished(&id(n), contents).await;
    }
    let report = fixture.run().await;
    assert_eq!(report.stopped, None);
    assert_eq!(
        (
            report.deleted.count,
            report.refused,
            report.held,
            report.remaining
        ),
        (total - 2, 1, 1, 0),
        "{report:?}"
    );
    assert!(fixture.kept(&id(7)) && fixture.kept(&id(9)));
    assert!(
        report.refusal_samples[0].starts_with(&id(7)),
        "{:?}",
        report.refusal_samples
    );
    assert!(fixture.commands() <= 16, "{} commands", fixture.commands());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hung_agy_releases_the_lock_and_deletes_nothing() {
    let fixture = Fixture::new("agy-retention-hang").await;
    fixture.finished(&id(1), "history").await;
    std::fs::write(fixture.home.path().join("hang"), "").unwrap();
    let report = fixture
        .run_leased(&|| Ok(None), Duration::from_millis(300), PASS_BUDGET)
        .await;
    assert_eq!((report.deleted.count, report.refused), (0, 1), "{report:?}");
    assert!(report.refusal_samples[0].contains("did not finish"));
    assert!(report.elapsed < Duration::from_secs(20));
    assert!(fixture.deletions.try_write().is_ok());
    assert!(fixture.kept(&id(1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_that_cannot_go_on_stops_and_keeps_everything() {
    let mut fixture = Fixture::new("agy-retention-stops").await;
    fixture.finished(&id(1), "history").await;

    let busy = fixture
        .run_leased(
            &|| Err("removal is pending".into()),
            CLEAN_TIMEOUT,
            PASS_BUDGET,
        )
        .await;
    assert_eq!(
        busy.stopped,
        Some(Stop::HomeBusy("removal is pending".into()))
    );
    assert!(busy.retry_soon());

    let spent = fixture
        .run_leased(&|| Ok(None), CLEAN_TIMEOUT, Duration::ZERO)
        .await;
    assert_eq!((spent.stopped, spent.remaining), (Some(Stop::Budget), 1));

    fixture.agy = "/nonexistent/agy".into();
    let missing = fixture.run().await;
    assert!(matches!(missing.stopped, Some(Stop::Agy(_))), "{missing:?}");
    assert!(!missing.retry_soon());

    let unmigrated = LocalDb::open_unsynced_for_test(fixture.home.path().join("unmigrated.db"))
        .await
        .unwrap();
    fixture.db = Arc::new(unmigrated);
    let unread = fixture.run().await;
    assert!(
        matches!(unread.stopped, Some(Stop::Record(_))),
        "{unread:?}"
    );
    assert!(fixture.kept(&id(1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_an_interrupted_pass_left_is_finished_without_agy() {
    let fixture = Fixture::new("agy-retention-interrupted").await;
    let home = fixture.home.path();
    fixture.finished(&id(1), "history").await;
    std::fs::remove_file(conversation_database(home, &id(1))).unwrap();
    session(&fixture.db, &id(2), "open", None, 0).await;
    written(&brain(home, &id(2)).join("note.txt"), "a note", NOW);

    let report = fixture.run().await;
    assert_eq!((report.deleted.count, fixture.commands()), (1, 0));
    assert!(!brain(home, &id(1)).exists() && brain(home, &id(2)).exists());
    assert!(!state(home)
        .join(format!("conversations/{}.db-shm", id(1)))
        .exists());
}

#[test]
fn a_linked_folder_is_not_followed() {
    let (home, personal) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    conversation(personal.path(), &id(1), "the operator's", 0);
    written(
        &state(personal.path()).join("log/cli-1.log"),
        "the operator's",
        1,
    );
    std::os::unix::fs::symlink(personal.path().join(".gemini"), home.path().join(".gemini"))
        .unwrap();
    let linked_home = home.path().join("agy-home");
    std::os::unix::fs::symlink(personal.path(), &linked_home).unwrap();
    for home in [home.path(), &linked_home] {
        assert!(scan(home).is_err());
        assert!(prune_logs(home, Duration::ZERO, SystemTime::now()).is_err());
    }
    assert!(state(personal.path()).join("log/cli-1.log").exists());
}

#[test]
fn old_logs_go_except_the_current_one() {
    let home = tempfile::tempdir().unwrap();
    let log = |name: &str| state(home.path()).join("log").join(name);
    written(&log("cli-old.log"), "old", NOW - 8 * DAY);
    written(&log("cli-current.log"), "current", NOW - 8 * DAY);
    written(&log("cli-new.log"), "new", NOW - 6 * DAY);
    std::os::unix::fs::symlink("log/cli-current.log", state(home.path()).join("cli.log")).unwrap();
    let pruned = prune_logs(
        home.path(),
        Duration::from_secs(7 * DAY as u64),
        UNIX_EPOCH + Duration::from_secs(NOW as u64),
    )
    .unwrap();
    assert_eq!((pruned.count, pruned.bytes), (1, 3));
    assert!(!log("cli-old.log").exists());
    assert!(log("cli-current.log").exists() && log("cli-new.log").exists());
    assert_eq!(
        prune_logs(
            tempfile::tempdir().unwrap().path(),
            Duration::ZERO,
            SystemTime::now()
        )
        .unwrap()
        .count,
        0
    );
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_scheduled_pass_covers_the_shared_home_and_every_profile() {
    use cairn_models::managed::{agy::AGY, testing::installed_release};

    let mut orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    let root = tempfile::tempdir().unwrap();
    let mut runtime = orch.models_runtime().clone();
    runtime.managed.agy = Arc::new(installed_release(&AGY, root.path(), CLEAN));
    orch.set_models_runtime_for_test(runtime);
    let account = uuid::Uuid::new_v4();
    let profile = cairn_common::paths::agy_profile_home(account);
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&profile)
        .unwrap();
    let mut store =
        cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir);
    store
        .register_agy_profile(format!("acc_{account}"), "profile@example.test", None, NOW)
        .unwrap();
    orch.save_credential_store(store).unwrap();
    let shared = cairn_common::paths::agy_home();
    for (n, home) in [(1, &shared), (2, &profile)] {
        for (n, status, reason) in [
            (n, "closed", Some("rotated_reseed")),
            (n + 10, "open", None),
        ] {
            session(&orch.db.local, &id(n), status, reason, 1).await;
            conversation(home, &id(n), "history", 1);
        }
    }

    assert!(
        orch.run_agy_conversation_retention().await,
        "a profile whose recovery has not run is asked again soon"
    );
    assert!(!conversation_database(&shared, &id(1)).exists());
    assert!(conversation_database(&profile, &id(2)).exists());

    orch.recover_agy_profiles().await.unwrap();
    assert!(!orch.run_agy_conversation_retention().await);
    assert!(!conversation_database(&profile, &id(2)).exists());
    assert!(!brain(&profile, &id(2)).exists());
    assert!(conversation_database(&shared, &id(11)).exists());
    assert!(conversation_database(&profile, &id(12)).exists());
}
