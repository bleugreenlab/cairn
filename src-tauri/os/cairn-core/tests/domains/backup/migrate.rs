use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_config::storage::DestinationTarget;
use cairn_core::backup::jj_job::{CaptureHook, StoreLayout, CAPTURE_HOOK};
use cairn_core::backup::migrate::*;
use cairn_core::backup::{JobContext, SnapshotSource};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::archival::progress;
use cairn_core_base::jj::project_store_dir;
use cairn_core_base::storage::content_store::{content_hash, ContentStore};
use cairn_core_base::storage::{FileContentStore, LocalDb, RowExt};
use cairn_storage::backend::BlobBackend;
use cairn_storage::backup::id::SnapshotId;
use cairn_storage::file::FileBackend;
use cairn_storage::keys::blob_key;
use cairn_storage::local_cas::LocalCasBackend;
use cairn_storage::testing::MockS3;
use cairn_vcs::jj::testing::{git, git_stdout, init_project};
use tokio::sync::watch;

use super::tests::{context, cow_supported, destination, orchestrator, settings};

struct Source {
    orch: Orchestrator,
    home: PathBuf,
    repo: PathBuf,
    jj: String,
}

fn add_store(orch: &Orchestrator, repo: &Path) -> PathBuf {
    let store = project_store_dir(&orch.config_dir, repo);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    cairn_core_base::jj::ensure_project_store(&jj, &store, repo).unwrap();
    store
}

async fn add_project(db: &LocalDb, id: &str, repo: &Path, hidden: bool, workspace: bool) {
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, hidden, is_workspace,
                               created_at, updated_at)
         VALUES (?1, 'default', ?1, ?1, ?2, ?3, ?4, 1, 1)",
        (
            id.to_string(),
            repo.to_string_lossy().into_owned(),
            i64::from(hidden),
            i64::from(workspace),
        ),
    )
    .await
    .unwrap();
}

async fn source() -> Option<Source> {
    let jj = cairn_vcs::jj::testing::jj_bin()?;
    let (orch, home) = orchestrator(Some(&jj)).await;
    if !cow_supported(&home) {
        return None;
    }
    std::fs::write(home.join(".gitignore"), "*\n!.gitignore\n!shared.rs\n").unwrap();
    init_project(&home);
    add_store(&orch, &home);
    let repo = tempfile::tempdir().unwrap().keep().join("old/app");
    std::fs::create_dir_all(&repo).unwrap();
    init_project(&repo);
    git(&repo, &["branch", "feature"]);
    git(
        &repo,
        &["remote", "add", "origin", "https://example.com/app.git"],
    );
    git(&repo, &["remote", "add", "disk", "/srv/only-here/app.git"]);
    add_store(&orch, &repo);
    let db = &orch.db.local;
    add_project(db, "home", &home, false, true).await;
    add_project(db, "app", &repo, false, false).await;
    add_project(db, "gone", Path::new("/nowhere/gone"), true, false).await;
    Some(Source {
        orch,
        home,
        repo,
        jj,
    })
}

fn target(root: &Path, jj: &str) -> RestoreTarget {
    let root = root.canonicalize().unwrap();
    RestoreTarget {
        home: root.join("cairn-home"),
        repositories: BTreeMap::new(),
        projects_root: Some(root.join("projects")),
        archive_path: None,
        jj_binary: jj.to_string(),
    }
}

fn has(report: &PreflightReport, code: FindingCode, severity: Severity) -> bool {
    report
        .findings
        .iter()
        .any(|finding| finding.code == code && finding.severity == severity)
}

async fn one(db: &LocalDb, sql: &'static str) -> String {
    db.query_one(sql, (), |row| row.text(0)).await.unwrap()
}

fn assert_untouched(target: &RestoreTarget) {
    let left: Vec<_> = std::fs::read_dir(&target.home)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name())
        .collect();
    assert!(left.is_empty(), "{left:?}");
    let projects = target.projects_root.as_ref().unwrap();
    let left: Vec<_> = std::fs::read_dir(projects)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name())
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

async fn assert_moved(source: &Source, target: &RestoreTarget, report: &MoveReport) {
    let repo = target.projects_root.as_ref().unwrap().join("app");
    let store = project_store_dir(&target.home, &repo);
    assert_ne!(
        store.file_name(),
        project_store_dir(&source.home, &source.repo).file_name()
    );
    let app = report.projects.iter().find(|p| p.key == "app").unwrap();
    assert!(app.materialized);
    assert_eq!(app.repo_path, repo.to_string_lossy());
    assert_eq!(app.store_path, store.to_string_lossy());
    assert_eq!(
        StoreLayout::resolve(&store).unwrap().git,
        repo.join(".git").canonicalize().unwrap()
    );
    assert_eq!(git_stdout(&repo, &["status", "--porcelain"]), "");
    assert_eq!(
        git_stdout(&repo, &["symbolic-ref", "HEAD"]),
        "refs/heads/main"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("shared.rs")).unwrap(),
        "base\n"
    );
    assert_eq!(
        git_stdout(&repo, &["remote", "get-url", "origin"]),
        "https://example.com/app.git"
    );
    assert!(!repo.join("uncommitted.txt").exists());
    assert!(target.home.join(".git").is_dir());
    assert!(target.home.join("shared.rs").is_file());
    assert!(!target.home.join(".host-move").exists());
    assert!(!target.home.join("blob-cache").exists());

    let db = LocalDb::open_unsynced_for_test(target.home.join("cairn.db"))
        .await
        .unwrap();
    let live = &source.orch.db.local;
    for sql in [
        "SELECT instance_id FROM backup_instance",
        "SELECT device_id FROM anon_device WHERE singleton = 1",
    ] {
        assert_eq!(one(&db, sql).await, one(live, sql).await);
    }
    assert_eq!(
        one(&db, "SELECT repo_path FROM projects WHERE id = 'app'").await,
        repo.to_string_lossy()
    );
    assert_eq!(
        one(&db, "SELECT repo_path FROM projects WHERE id = 'home'").await,
        target.home.to_string_lossy()
    );
    assert_eq!(
        one(&db, "SELECT store_path FROM held_publications").await,
        store.to_string_lossy()
    );
    assert_eq!(
        one(&db, "SELECT repository_path FROM held_publications").await,
        repo.to_string_lossy()
    );
}

async fn hold_a_commit(source: &Source) {
    source
        .orch
        .db
        .local
        .execute(
            "INSERT INTO held_publications (attempt_id, project_id, store_path, repository_path,
                branch, base_commit, delta_commit, commit_message, last_error, created_at,
                updated_at)
             VALUES ('a', 'app', ?1, ?2, 'feature', 'b', 'd', 'm', 'e', 1, 1)",
            (
                project_store_dir(&source.home, &source.repo)
                    .to_string_lossy()
                    .into_owned(),
                source.repo.to_string_lossy().into_owned(),
            ),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_local_home_moves_to_new_paths_and_a_failed_restore_leaves_nothing() {
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    std::fs::write(source.repo.join("uncommitted.txt"), "mine").unwrap();
    std::fs::write(
        source.home.join("settings.yaml"),
        "servedApi:\n  bind: 0.0.0.0:8090\n  tls:\n    certPath: /etc/here.pem\n    \
         keyPath: /etc/here.key\n",
    )
    .unwrap();
    std::fs::write(source.home.join("credentials.yaml"), "secret").unwrap();
    let archived = b"archived history".to_vec();
    FileContentStore::open(source.home.join("archive"))
        .put(&content_hash(&archived), &archived)
        .await
        .unwrap();
    let (small, large) = (vec![1u8; 100], vec![2u8; 200 * 1024]);
    {
        let buckets = LocalCasBackend::new(source.home.join("bucket-blobs"));
        for blob in [&small, &large] {
            buckets
                .put_bytes(&blob_key(&content_hash(blob)).unwrap(), blob.clone().into())
                .await
                .unwrap();
        }
    }

    let transfer = tempfile::tempdir().unwrap();
    let bundle = transfer.path().canonicalize().unwrap();
    let mut folder = destination();
    folder.target = DestinationTarget::Directory {
        path: bundle.to_string_lossy().into_owned(),
    };
    let (_cancel, cancelled) = watch::channel(false);
    let ctx = JobContext::with_backend(
        &source.orch,
        Arc::new(FileBackend::confined(bundle.clone())),
        &folder,
        cancelled,
    )
    .await
    .unwrap();

    let request = PreflightRequest::default();
    let audit = preflight(&ctx.db, &source.home, None, &request)
        .await
        .unwrap();
    assert_eq!(audit.blockers().count(), 0, "{:?}", audit.findings);
    for code in [
        FindingCode::UncommittedFiles,
        FindingCode::LocalRemote,
        FindingCode::LeftBehind,
        FindingCode::HeldPublications,
        FindingCode::HostPath,
        FindingCode::HomeEntryStays,
    ] {
        assert!(
            has(&audit, code, Severity::Warning),
            "{code:?}: {:?}",
            audit.findings
        );
    }

    let manifest = export(&ctx, None, &request).await.unwrap();
    let from = ctx.source();
    let move_id = manifest.snapshot_id.clone();

    let interrupted = tempfile::tempdir().unwrap();
    let place = target(interrupted.path(), &source.jj);
    let theirs = place
        .projects_root
        .as_ref()
        .unwrap()
        .join(format!(".app.cairn-move-{move_id}/theirs"));
    std::fs::create_dir_all(theirs.parent().unwrap()).unwrap();
    std::fs::write(&theirs, "keep").unwrap();
    let hook: PlaceHook = Arc::new(|placed: &Path| {
        assert!(!placed.ends_with("archive"), "the restore stops here");
    });
    let (stopped_from, stopped_id, stopped_at) = (from.clone(), move_id.clone(), place.clone());
    let stopped = cairn_common::task::spawn(PLACE_HOOK.scope(hook, async move {
        restore(&stopped_from, &stopped_id, &stopped_at).await
    }))
    .await;
    assert!(stopped.unwrap_err().is_panic());
    assert!(place.projects_root.as_ref().unwrap().join("app").is_dir());
    assert!(!place.home.join("cairn.db").exists());
    assert!(verify(&from, &move_id, &place)
        .await
        .unwrap_err()
        .contains("did not finish"));

    let report = restore(&from, &move_id, &place).await.unwrap();
    assert_moved(&source, &place, &report).await;
    assert_eq!(report.blobs, 4);
    assert_eq!(
        FileContentStore::open_existing(place.home.join("archive"))
            .get(&content_hash(&archived))
            .await
            .unwrap(),
        Some(archived)
    );
    {
        let buckets = LocalCasBackend::new(place.home.join("bucket-blobs"));
        for blob in [&small, &large] {
            let key = blob_key(&content_hash(blob)).unwrap();
            assert_eq!(
                buckets.get_bytes(&key).await.unwrap().unwrap().as_ref(),
                blob.as_slice()
            );
        }
    }
    assert!(std::fs::read_to_string(place.home.join("settings.yaml"))
        .unwrap()
        .contains("0.0.0.0:8090"));
    assert!(!place.home.join("credentials.yaml").exists());
    verify(&from, &move_id, &place).await.unwrap();

    let live = restore(&from, &move_id, &place).await.unwrap_err();
    assert!(live.contains("already a Cairn home"), "{live}");
    assert_eq!(std::fs::read_to_string(&theirs).unwrap(), "keep");

    let repo = place.projects_root.as_ref().unwrap().join("app");
    for elsewhere in [
        ["checkout", "-q", "feature"],
        ["checkout", "-q", "--detach"],
    ] {
        git(&repo, &elsewhere);
        assert_eq!(git_stdout(&repo, &["status", "--porcelain"]), "");
        let moved = verify(&from, &move_id, &place).await.unwrap_err();
        assert!(moved.contains("HEAD is"), "{moved}");
    }
    git(&repo, &["checkout", "-q", "main"]);
    verify(&from, &move_id, &place).await.unwrap();

    let store = project_store_dir(&place.home, &repo);
    let jj = cairn_core_base::jj::environment(&source.jj, &place.home);
    let operation = || {
        let args = [
            "op",
            "log",
            "-n1",
            "--no-graph",
            "-T",
            "id",
            "--ignore-working-copy",
        ];
        jj.run(&store, &args, "read the newest operation").unwrap()
    };
    let before = operation();
    git(&repo, &["config", "user.email", "p@e.com"]);
    git(&repo, &["config", "user.name", "P"]);
    git(
        &repo,
        &["commit", "-q", "--allow-empty", "-m", "after the move"],
    );
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
    assert_ne!(before, operation(), "the moved store takes new operations");

    let occupied = tempfile::tempdir().unwrap();
    let taken = target(occupied.path(), &source.jj);
    let theirs = taken.projects_root.as_ref().unwrap().join("app/theirs");
    std::fs::create_dir_all(theirs.parent().unwrap()).unwrap();
    std::fs::write(&theirs, "keep").unwrap();
    let refused = restore(&from, &move_id, &taken).await.unwrap_err();
    assert!(refused.contains("already exists"), "{refused}");
    assert_eq!(std::fs::read_to_string(&theirs).unwrap(), "keep");
    assert!(!taken.home.exists());

    let blobs = manifest.blobs.as_ref().unwrap();
    let index = cairn_storage::backup::tree::Index::from_bytes(
        &from.backend.get_bytes(&blobs.key).await.unwrap().unwrap(),
    )
    .unwrap();
    let damaged = bundle.join(index.referenced_keys().first().unwrap());
    let mut bytes = std::fs::read(&damaged).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&damaged, bytes).unwrap();
    let corrupt = tempfile::tempdir().unwrap();
    let nothing = target(corrupt.path(), &source.jj);
    restore(&from, &move_id, &nothing).await.unwrap_err();
    assert_untouched(&nothing);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_s3_home_moves_without_its_cache_and_never_strands_local_objects() {
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    cairn_config::storage::set_storage_settings(&source.home, Some(&settings())).unwrap();
    std::fs::create_dir_all(source.home.join("blob-cache")).unwrap();
    std::fs::write(source.home.join("blob-cache/cached"), "disposable").unwrap();
    let legacy = b"not yet in S3";
    FileContentStore::open(source.home.join("archive"))
        .put(&content_hash(legacy), legacy)
        .await
        .unwrap();
    let s3 = MockS3::start().await;
    let (ctx, _cancel) = context(&source.orch, &s3).await;
    let request = PreflightRequest::default();

    let audit = preflight(&ctx.db, &source.home, None, &request)
        .await
        .unwrap();
    assert_eq!(audit.storage_backend, "s3");
    assert!(has(
        &audit,
        FindingCode::LocalOnlyArchive,
        Severity::Blocker
    ));
    let refused = export(&ctx, None, &request).await.unwrap_err();
    assert!(refused.contains("have not reached S3"), "{refused}");
    std::fs::remove_dir_all(source.home.join("archive")).unwrap();

    let unmounted = progress::Progress {
        watermark: None,
        cursor: Some(source.home.join("archive").to_string_lossy().into_owned()),
    };
    progress::save(&ctx.db, progress::ARCHIVE_ROOT, &unmounted)
        .await
        .unwrap();
    for drain_record in [
        "SELECT 1",
        "INSERT INTO archive_remote_migration (id, remaining_objects, completed_at, updated_at)
         VALUES (1, 0, 2, 2)",
    ] {
        ctx.db.execute_script(drain_record).await.unwrap();
        let refused = export(&ctx, None, &request).await.unwrap_err();
        assert!(refused.contains("is offline"), "{refused}");
    }
    FileContentStore::open(source.home.join("archive"))
        .status()
        .unwrap();

    git(
        &source.repo,
        &[
            "remote",
            "set-url",
            "disk",
            "https://user:token@example.com/app.git",
        ],
    );
    let refused = export(&ctx, None, &request).await.unwrap_err();
    assert!(refused.contains("holds a credential"), "{refused}");
    assert!(!refused.contains("token"), "{refused}");
    git(&source.repo, &["remote", "remove", "disk"]);

    let (repo, head) = (
        source.repo.clone(),
        git_stdout(&source.repo, &["rev-parse", "HEAD"]),
    );
    let app_store = project_store_dir(&source.home, &source.repo);
    let hook: CaptureHook = Arc::new(move |phase, store| {
        if phase == "uploaded" && store == app_store {
            std::fs::write(repo.join(".git/refs/heads/late"), format!("{head}\n")).unwrap();
        }
    });
    let changed = CAPTURE_HOOK
        .scope(hook, export(&ctx, None, &request))
        .await
        .unwrap_err();
    assert!(changed.contains("changed while the home"), "{changed}");

    let manifest = export(&ctx, None, &request).await.unwrap();
    assert!(manifest.blobs.is_none());
    let root = tempfile::tempdir().unwrap();
    let place = target(root.path(), &source.jj);
    let from = SnapshotSource {
        backend: ctx.backend.clone(),
        prefix: ctx.prefix.clone(),
        instance_id: ctx.instance_id.clone(),
    };
    let report = restore(&from, &manifest.snapshot_id, &place).await.unwrap();
    assert_moved(&source, &place, &report).await;
    assert_eq!(
        cairn_config::storage::load_storage_settings(&place.home).unwrap(),
        settings()
    );
    assert!(!place.home.join("archive").exists());
    let moved = LocalDb::open_unsynced_for_test(place.home.join("cairn.db"))
        .await
        .unwrap();
    assert_eq!(
        progress::load(&moved, progress::ARCHIVE_ROOT)
            .await
            .unwrap()
            .cursor,
        None
    );
    drop(moved);
    let unknown = SnapshotId::mint(chrono::Utc::now());
    assert!(verify(&from, &unknown, &place).await.is_err());
}

#[tokio::test]
async fn every_column_that_records_a_store_or_repository_path_is_rewritten() {
    let root = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(root.path().join("cairn.db"))
        .await
        .unwrap();
    let columns = db
        .query_all(
            "SELECT m.name, c.name FROM sqlite_master m JOIN pragma_table_info(m.name) c
              WHERE m.type = 'table'
                AND c.name IN ('store_path', 'repository_path', 'repo_path', 'local_repo_path')
              ORDER BY m.name, c.name",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    let mut expected: Vec<(String, String)> = STORE_PATH_TABLES
        .iter()
        .map(|table| (table.to_string(), "store_path".to_string()))
        .chain([
            ("held_publications".into(), "repository_path".into()),
            ("projects".into(), "repo_path".into()),
        ])
        .collect();
    expected.sort();
    assert_eq!(columns, expected);
}
