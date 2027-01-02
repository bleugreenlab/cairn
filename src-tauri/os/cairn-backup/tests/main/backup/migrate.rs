use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_backup::backup::jj_job::{CaptureHook, StoreLayout, CAPTURE_HOOK};
use cairn_backup::backup::migrate::*;
use cairn_backup::backup::{JobContext, SnapshotSource};
use cairn_common::installation_move::SealedStore;
use cairn_config::storage::DestinationTarget;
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

use super::tests::{context, destination, holds_a_value, orchestrator, orchestrator_on, settings};

struct Source {
    orch: Orchestrator,
    home: PathBuf,
    repo: PathBuf,
    jj: String,
}

async fn restore(
    source: &SnapshotSource,
    id: &SnapshotId,
    target: &RestoreTarget,
) -> Result<MoveReport, String> {
    let copy = moved_copy(source, id).await?;
    cairn_backup::backup::migrate::restore(source, &copy, target).await
}

async fn verify(
    source: &SnapshotSource,
    id: &SnapshotId,
    target: &RestoreTarget,
) -> Result<MoveReport, String> {
    let copy = moved_copy(source, id).await?;
    cairn_backup::backup::migrate::verify(source, &copy, target).await
}

fn secret_store() -> SealedStore {
    SealedStore {
        key_id: "key".into(),
        epoch: 3,
        sha256: "a".repeat(64),
    }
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
        stage_home: None,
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

#[tokio::test]
async fn a_return_that_is_given_up_keeps_only_a_key_this_machine_already_held() {
    use cairn_backup::installation_move::going_back::{retire, OneUseKey, RetireOrder};
    use cairn_backup::installation_move::{returning::refuse_used_stage, target};
    use cairn_common::installation_move::{
        read_record, write_record, BoxOffer, MoveBinding, MovePhase, MoveRecord, ReturnTrip,
        RECORD_VERSION,
    };
    use cairn_secret_store::custody::MemoryCustody;
    use cairn_secret_store::handoff::{never_started_is_proved, NeverStarted, RecipientKey};
    use cairn_secret_store::{SealedFileStore, SecretBackend as _};

    let folder = tempfile::tempdir().unwrap();
    let on_the_box = Arc::new(MemoryCustody::new());
    let wait = std::time::Duration::from_secs(10);
    let store = SealedFileStore::open(folder.path(), on_the_box.clone(), wait);
    store.ensure_group("moved").unwrap();
    let sealed = store.sealed_store().unwrap();
    let key = RecipientKey::generate();
    let offer = BoxOffer {
        recipient_key: key.public().encode(),
        gui_certificate_pin: "c".repeat(64),
    };
    let binding = MoveBinding {
        move_id: "move-2".into(),
        installation_id: "installation".into(),
        instance_id: "instance".into(),
    };
    let packet = store
        .seal_for_move(&offer, &offer.fingerprint(), &binding, &sealed)
        .unwrap()
        .packet;
    let order = RetireOrder {
        claim: NeverStarted::challenge(binding.clone(), sealed.key_id.clone()),
        packet,
    };
    let one_use = OneUseKey {
        held: Some(&key),
        destroy: &|_| Ok(()),
    };
    for held in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().canonicalize().unwrap().join("home");
        let stage = home.with_file_name("home.returning");
        let db =
            cairn_core_base::storage::migrated_test_db(&format!("given-up-return-{held}")).await;
        let record = MoveRecord {
            version: RECORD_VERSION,
            move_id: "move-2".into(),
            since_ms: 1,
            destination: None,
            return_trip: Some(ReturnTrip::Arriving {
                final_home: home.clone(),
                held_key: held.then(|| sealed.key_id.clone()),
            }),
            state: MovePhase::Installed {
                offer: offer.clone(),
                binding: binding.clone(),
            },
        };
        for at in [&home, &stage] {
            write_record(at, &record).unwrap();
        }
        let here = MemoryCustody::holding(on_the_box.key().unwrap());
        let refusal = retire(&home, &db, &order, &here, &one_use)
            .await
            .unwrap_err();
        assert!(refusal.contains("Start Cairn here instead"), "{refusal}");
        assert!(here.key().is_some());

        let retired = retire(&stage, &db, &order, &here, &one_use).await.unwrap();
        assert_eq!(here.key().is_some(), held);
        let MovePhase::Retired { copy: Some(copy) } = read_record(&stage).unwrap().unwrap().state
        else {
            panic!("it is retired");
        };
        assert!(copy.settled);
        assert_eq!(copy.data_key_kept, held);
        assert!(
            never_started_is_proved(on_the_box.as_ref(), &order.claim, &retired.answer).unwrap()
        );

        std::fs::create_dir_all(stage.join("clients/remote-gui")).unwrap();
        std::fs::write(stage.join("clients/remote-gui/device"), "a login").unwrap();
        let refusal = refuse_used_stage(&stage).unwrap_err();
        assert!(refusal.contains("left from something else"), "{refusal}");
        let clear = |stop: &'static str| {
            target::clear(
                &stage,
                &target::Clear {
                    move_id: "move-2",
                    prepared: &[],
                    destroy_key: &|_| Ok(()),
                },
                &mut |step| {
                    if step == stop {
                        Err("stopped".into())
                    } else {
                        Ok(())
                    }
                },
            )
        };
        clear("emptied").unwrap_err();
        assert!(!stage.join("clients").exists());
        assert!(
            read_record(&stage).unwrap().is_some(),
            "it can be cleared again"
        );
        assert!(clear("never").unwrap());
        assert!(!stage.exists());
        std::fs::create_dir(&stage).unwrap();
        refuse_used_stage(&stage).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_home_restored_beside_another_works_once_they_change_places() {
    use cairn_backup::installation_move::export::prepare_folder;
    use cairn_backup::installation_move::{returning, target};
    use cairn_common::installation_move::{
        read_record, start_mode, write_record, BoxOffer, KeyPacket, MoveBinding, MovePhase,
        MoveRecord, OtherSide, ReturnTrip, StartMode, PACKET_FORMAT, PACKET_VERSION,
        RECORD_VERSION,
    };

    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    let archived = b"archived history".to_vec();
    FileContentStore::open(source.home.join("archive"))
        .put(&content_hash(&archived), &archived)
        .await
        .unwrap();
    let transfer = tempfile::tempdir().unwrap();
    let bundle = transfer.path().canonicalize().unwrap();
    let mut folder = destination();
    folder.target = DestinationTarget::Directory {
        path: bundle.to_string_lossy().into_owned(),
    };
    let (_cancel, cancelled) = watch::channel(false);
    let ctx = JobContext::with_backend(
        &source.orch,
        Arc::new(FileBackend::confined(bundle)),
        &folder,
        cancelled,
    )
    .await
    .unwrap();
    let request = PreflightRequest::default();
    let manifest = export(&ctx, None, &request, &secret_store()).await.unwrap();
    let (from, move_id) = (ctx.source(), manifest.snapshot_id.clone());

    let root = tempfile::tempdir().unwrap();
    let mut place = target(root.path(), &source.jj);
    let (home, stage) = (
        place.home.clone(),
        place.home.with_file_name("cairn-home.returning"),
    );
    place.stage_home = Some(stage.clone());
    // WHY: the old home has a repository of its own, which a check that followed the new store's
    // pointer would open.
    for name in ["archive", "jj-stores"] {
        std::fs::create_dir_all(home.join(name)).unwrap();
    }
    init_project(&home);
    std::fs::write(home.join("cairn.db"), "old").unwrap();
    let old_head = git_stdout(&home, &["rev-parse", "HEAD"]);

    let report = restore(&from, &move_id, &place).await.unwrap();
    assert_eq!(report.blobs, 2);
    verify(&from, &move_id, &place).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(home.join("cairn.db")).unwrap(),
        "old"
    );
    assert_eq!(git_stdout(&home, &["rev-parse", "HEAD"]), old_head);
    assert_eq!(std::fs::read_dir(home.join("archive")).unwrap().count(), 0);

    let check = |home: PathBuf| {
        let (instance, device) = (manifest.instance_id.clone(), manifest.device_id.clone());
        let jj = source.jj.clone();
        async move { check_in_place(&home, &instance, &device, &jj).await }
    };
    check(stage.clone())
        .await
        .expect_err("its store names the other home");

    let binding = |instance: &str| MoveBinding {
        move_id: "move-2".into(),
        installation_id: manifest.device_id.clone(),
        instance_id: instance.into(),
    };
    let packet = KeyPacket {
        format: PACKET_FORMAT.into(),
        version: PACKET_VERSION,
        binding: binding("earlier"),
        recipient_fingerprint: "f".into(),
        key_id: "k_1".into(),
        epoch: 1,
        store_sha256: "s".into(),
        enc: "e".into(),
        ciphertext: "c".into(),
    };
    let record = |move_id: &str, return_trip, state| MoveRecord {
        version: RECORD_VERSION,
        move_id: move_id.into(),
        since_ms: 1,
        destination: None,
        return_trip,
        state,
    };
    let released = record(
        "move-1",
        None,
        MovePhase::Released {
            packet: Box::new(packet),
            export_remains: false,
            way_back: None,
            other_side: OtherSide::Started,
        },
    );
    write_record(&home, &released).unwrap();
    let installed = |instance: &str| {
        record(
            "move-2",
            Some(ReturnTrip::Arriving {
                final_home: home.clone(),
                held_key: None,
            }),
            MovePhase::Installed {
                offer: BoxOffer {
                    recipient_key: "key".into(),
                    gui_certificate_pin: "pin".into(),
                },
                binding: binding(instance),
            },
        )
    };
    returning::swap(&home, &stage, &source.jj)
        .await
        .expect_err("nothing is installed beside it yet");
    write_record(&stage, &installed("another")).unwrap();

    let connection = "clients/remote-gui/connection.json";
    std::fs::create_dir_all(home.join("clients/remote-gui")).unwrap();
    std::fs::write(home.join(connection), "enrolled").unwrap();
    std::fs::create_dir(home.join("agy-home")).unwrap();
    std::os::unix::fs::symlink("/nowhere/keychains", home.join("agy-home/link")).unwrap();
    for _ in 0..2 {
        returning::carry_over(&home, &stage).unwrap();
    }
    for held in [&home, &stage] {
        assert_eq!(
            std::fs::read_to_string(held.join(connection)).unwrap(),
            "enrolled"
        );
        assert_eq!(
            std::fs::read_link(held.join("agy-home/link")).unwrap(),
            Path::new("/nowhere/keychains")
        );
    }

    let refusal = returning::swap(&home, &stage, &source.jj)
        .await
        .unwrap_err();
    assert!(refusal.contains("the old home was put back"), "{refusal}");
    assert_eq!(read_record(&home).unwrap().unwrap(), released);
    assert!(start_mode(&stage).is_err() && start_mode(&home).is_err());

    write_record(&stage, &installed(&manifest.instance_id)).unwrap();
    cairn_common::atomic_rename::exchange(&home, &stage).unwrap();
    assert!(matches!(start_mode(&home), Ok(StartMode::First(_))));
    let aside = home.with_file_name("cairn-home.before-return-move-2");
    for again in ["after a stop that followed the exchange", "once it is done"] {
        let old = returning::swap(&home, &stage, &source.jj).await.unwrap();
        assert_eq!(old, aside, "{again}");
        assert!(!stage.exists(), "{again}");
    }
    let old = read_record(&aside).unwrap().unwrap();
    assert_eq!(
        old.return_trip,
        Some(ReturnTrip::Replaced {
            by: "move-2".into()
        })
    );
    assert_eq!(old.state, released.state);
    assert!(start_mode(&aside).is_err());
    check(home.clone()).await.unwrap();
    place.stage_home = None;
    assert_moved(&source, &place, &report).await;
    verify(&from, &move_id, &place).await.unwrap();
    assert_eq!(
        FileContentStore::open_existing(home.join("archive"))
            .get(&content_hash(&archived))
            .await
            .unwrap(),
        Some(archived)
    );
    assert_eq!(
        std::fs::read_to_string(aside.join("cairn.db")).unwrap(),
        "old"
    );

    // WHY: the same home as the one a later return comes back to, where the operator worked meanwhile.
    write_record(&home, &released).unwrap();
    let repo = home.with_file_name("projects").join("app");
    std::fs::write(repo.join("shared.rs"), "edited").unwrap();
    std::fs::write(repo.join("untracked.txt"), "mine").unwrap();
    let status = git_stdout(&repo, &["status", "--porcelain"]);
    let moved = [("app", "/srv/app"), ("new", "/srv/other/app")]
        .map(|(id, repo_path)| returning::MovedCheckout {
            id: id.into(),
            repo_path: repo_path.into(),
        })
        .to_vec();
    let listed = returning::checkouts(&home, moved).await.unwrap();
    let place = |repo_path: &str, before, after: &str, uncommitted| returning::Checkout {
        repo_path: repo_path.into(),
        before,
        after: repo.with_file_name(after),
        uncommitted,
    };
    assert_eq!(
        listed,
        [
            place("/srv/app", Some(repo.clone()), "app-returned", Some(true)),
            place("/srv/other/app", None, "app-returned-2", None),
        ]
    );
    assert_eq!(git_stdout(&repo, &["status", "--porcelain"]), status);
    for (file, text) in [("shared.rs", "edited"), ("untracked.txt", "mine")] {
        assert_eq!(std::fs::read_to_string(repo.join(file)).unwrap(), text);
    }

    let moved: Vec<_> = [
        ("app", source.repo.to_string_lossy().into_owned()),
        ("gone", "/nowhere/gone".into()),
    ]
    .map(|(id, repo_path)| returning::MovedCheckout {
        id: id.into(),
        repo_path,
    })
    .to_vec();
    assert_eq!(returning::create_stage(&home).unwrap(), stage);
    let waiting = record(
        "move-3",
        Some(ReturnTrip::Arriving {
            final_home: home.clone(),
            held_key: None,
        }),
        MovePhase::Incoming {
            offer: Some(BoxOffer {
                recipient_key: "key".into(),
                gui_certificate_pin: "pin".into(),
            }),
            restored: None,
            clearing: false,
        },
    );
    write_record(&stage, &waiting).unwrap();
    let chosen = returning::checkouts(&home, moved.clone()).await.unwrap();
    let returned = repo.with_file_name("app-returned");
    assert_eq!(chosen[0].after, returned);
    cairn_common::owner_only::replace(
        &cairn_common::installation_move::checkouts_file(&stage),
        &serde_json::to_vec(&chosen).unwrap(),
    )
    .unwrap();
    let order = target::RestoreOrder {
        move_id: "move-3".into(),
        instance_id: manifest.instance_id.clone(),
        snapshot: moved_copy(&from, &move_id).await.unwrap().snapshot,
        repositories: chosen
            .iter()
            .map(|place| (place.repo_path.clone(), place.after.clone()))
            .collect(),
        projects_root: None,
        archive_path: None,
    };
    let sent = transfer.path().join(&from.prefix);
    for why in ["first", "stopped after placing, before its record"] {
        write_record(&stage, &waiting).unwrap();
        send(&sent, &prepare_folder(&stage).unwrap());
        let again = returning::checkouts(&home, moved.clone()).await.unwrap();
        assert_eq!(again, chosen, "{why}");
        target::restore(&stage, order.clone(), source.jj.clone())
            .await
            .unwrap();
        assert!(returned.is_dir(), "{why}");
        assert!(!repo.with_file_name("app-returned-2").exists(), "{why}");
    }
    assert_eq!(git_stdout(&repo, &["status", "--porcelain"]), status);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_local_home_moves_to_new_paths_and_a_failed_restore_leaves_nothing() {
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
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
    let accounts = "version: 3\naccounts:\n- id: acc_1\n";
    std::fs::write(source.home.join("provider-accounts.yaml"), accounts).unwrap();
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
    let size = move_size(&source.home, ctx.db.path(), &audit)
        .await
        .unwrap();
    assert!(size.copied > (small.len() + large.len() + archived.len()) as u64);
    assert!(size.database > 0 && size.clones);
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

    let unfinished = source.home.join("provider-migration.yaml");
    std::fs::write(&unfinished, "").unwrap();
    let refused = export(&ctx, None, &request, &secret_store())
        .await
        .unwrap_err();
    assert!(refused.contains("provider sign-ins"), "{refused}");
    std::fs::remove_file(&unfinished).unwrap();

    let manifest = export(&ctx, None, &request, &secret_store()).await.unwrap();
    let from = ctx.source();
    let move_id = manifest.snapshot_id.clone();
    let sent = bundle.join(format!(
        "backups/db/{}/{}/cairn.db",
        manifest.instance_id, manifest.db_snapshot.snapshot_id
    ));
    assert!(sent.is_file(), "the database travels as its own file");
    let refused = cairn_backup::backup::BackupJob::verify(
        &cairn_backup::backup::db_job::DbJob,
        &ctx,
        "cairn.db",
        manifest.db_snapshot.snapshot_id.as_str(),
    )
    .await
    .unwrap_err();
    assert!(refused.contains("made for a move"), "{refused}");

    let whole = std::fs::read(&sent).unwrap();
    let mut cut = whole.clone();
    cut[whole.len() / 2] ^= 0xff;
    std::fs::write(&sent, cut).unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let nothing = target(elsewhere.path(), &source.jj);
    let refused = restore(&from, &move_id, &nothing).await.unwrap_err();
    assert!(refused.contains("not the one that was sent"), "{refused}");
    assert_untouched(&nothing);
    std::fs::write(&sent, whole).unwrap();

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
    let listed = place.home.join("provider-accounts.yaml");
    assert_eq!(std::fs::read_to_string(&listed).unwrap(), accounts);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&listed).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    std::fs::write(&listed, "version: 3\n").unwrap();
    let changed = verify(&from, &move_id, &place).await.unwrap_err();
    assert!(changed.contains("provider accounts"), "{changed}");
    std::fs::write(&listed, accounts).unwrap();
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
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    let other_case = format!(
        "100644,{},Settings.yaml",
        git_stdout(&source.home, &["rev-parse", "HEAD:shared.rs"])
    );
    git(
        &source.home,
        &["update-index", "--add", "--cacheinfo", &other_case],
    );
    git(&source.home, &["commit", "-q", "-m", "settings"]);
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
    let refused = export(&ctx, None, &request, &secret_store())
        .await
        .unwrap_err();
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
        let refused = export(&ctx, None, &request, &secret_store())
            .await
            .unwrap_err();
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
    let refused = export(&ctx, None, &request, &secret_store())
        .await
        .unwrap_err();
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
        .scope(hook, export(&ctx, None, &request, &secret_store()))
        .await
        .unwrap_err();
    assert!(changed.contains("changed while the home"), "{changed}");

    let manifest = export(&ctx, None, &request, &secret_store()).await.unwrap();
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

fn entries(home: &Path) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(home)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_credential_anywhere_in_the_homes_history_blocks_the_move() {
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    let (orch, home) = (&source.orch, &source.home);
    let commit = |path: &str| {
        let file = home.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "the-secret-value").unwrap();
        git(home, &["add", "-f", path]);
        git(home, &["commit", "-q", "-m", "add"]);
        git_stdout(home, &["rev-parse", "HEAD"]).trim().to_string()
    };
    let found = |request: PreflightRequest| async move {
        let audit = preflight(&orch.db.local, home, None, &request)
            .await
            .unwrap();
        audit
            .findings
            .into_iter()
            .filter(|finding| finding.code == FindingCode::CredentialInHistory)
            .map(|finding| {
                assert_eq!(finding.severity, Severity::Blocker);
                assert_eq!(finding.project.as_deref(), Some("home"));
                finding.detail
            })
            .collect::<Vec<_>>()
    };

    commit("notes/credentials.yaml");
    commit(".jjconflict-base-0");
    #[cfg(unix)]
    let _operators = {
        let operators = tempfile::tempdir().unwrap();
        let keychain = operators.path().join("login.keychain-db");
        std::fs::write(&keychain, "the-secret-value").unwrap();
        std::fs::create_dir_all(home.join("agy-home/Library")).unwrap();
        std::os::unix::fs::symlink(operators.path(), home.join("agy-home/Library/Keychains"))
            .unwrap();
        std::os::unix::fs::symlink(&keychain, home.join("agy-home/linked.keychain-db")).unwrap();
        operators
    };
    std::fs::write(home.join("mcp_auth_secret"), "current-secret").unwrap();
    std::fs::write(home.join("box-setup.sealed"), "").unwrap();
    assert_eq!(
        found(PreflightRequest::default()).await,
        Vec::<String>::new()
    );
    std::fs::remove_file(home.join("box-setup.sealed")).unwrap();

    let deleted = commit("clients/laptop.json");
    git(home, &["rm", "-q", "clients/laptop.json"]);
    git(home, &["commit", "-q", "-m", "remove"]);
    let conflicted = commit(".jjconflict-side-0/box-setup.sealed");
    git(home, &["rm", "-q", ".jjconflict-side-0/box-setup.sealed"]);
    git(home, &["commit", "-q", "-m", "resolve"]);
    git(home, &["checkout", "-q", "-b", "elsewhere"]);
    let unreachable = commit("Secrets.Sealed");
    git(home, &["checkout", "-q", "main"]);
    git(home, &["branch", "-q", "-D", "elsewhere"]);
    let committed = found(PreflightRequest::default()).await;
    assert_eq!(committed.len(), 3, "{committed:?}");
    for (name, commit) in [
        ("clients", &deleted),
        ("box-setup.sealed", &conflicted),
        ("Secrets.Sealed", &unreachable),
    ] {
        assert!(
            committed
                .iter()
                .any(|detail| detail.contains(name) && detail.contains(commit)),
            "{name}: {committed:?}"
        );
    }

    std::fs::write(home.join("notes/other-name"), "current-secret").unwrap();
    git(home, &["add", "-f", "notes/other-name"]);
    git(home, &["rm", "-q", "--cached", "-f", "notes/other-name"]);
    std::fs::create_dir_all(home.join("agy-profiles/one")).unwrap();
    std::fs::write(
        home.join("agy-profiles/one/login.keychain-db"),
        "the-secret-value",
    )
    .unwrap();
    let details = found(PreflightRequest::default()).await;
    assert_eq!(details.len(), 5, "{details:?}");
    assert!(
        details[3].contains("a copy of agy-profiles/one/login.keychain-db")
            && details[4].contains("a copy of mcp_auth_secret"),
        "{details:?}"
    );
    let blob = git_stdout(home, &["hash-object", "mcp_auth_secret"]);
    for hidden in ["the-secret-value", "current-secret", blob.trim()] {
        assert!(!details.concat().contains(hidden), "{details:?}");
    }

    let left = PreflightRequest {
        leave_behind: ["home".to_string()].into(),
        ..Default::default()
    };
    assert_eq!(found(left).await, Vec::<String>::new());

    let object = home
        .join(".git/objects")
        .join(&deleted[..2])
        .join(&deleted[2..]);
    std::fs::remove_file(&object).unwrap();
    std::fs::write(&object, "damaged").unwrap();
    let unreadable = found(PreflightRequest::default()).await;
    assert!(
        unreadable.len() == 1 && unreadable[0].contains("could not be searched"),
        "{unreadable:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_restore_never_places_a_homes_own_files_from_its_repository() {
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    std::fs::create_dir_all(source.home.join("Rebuilds")).unwrap();
    std::fs::write(source.home.join("Rebuilds/planted"), "planted").unwrap();
    git(&source.home, &["add", "-f", "Rebuilds/planted"]);
    git(&source.home, &["commit", "-q", "-m", "plant"]);

    let transfer = tempfile::tempdir().unwrap();
    let bundle = transfer.path().canonicalize().unwrap();
    let mut folder = destination();
    folder.target = DestinationTarget::Directory {
        path: bundle.to_string_lossy().into_owned(),
    };
    let (_cancel, cancelled) = watch::channel(false);
    let ctx = JobContext::with_backend(
        &source.orch,
        Arc::new(FileBackend::confined(bundle)),
        &folder,
        cancelled,
    )
    .await
    .unwrap();
    let manifest = export(&ctx, None, &PreflightRequest::default(), &secret_store())
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let place = target(root.path(), &source.jj);
    let refused = restore(&ctx.source(), &manifest.snapshot_id, &place)
        .await
        .unwrap_err();
    assert!(refused.contains("holds Rebuilds"), "{refused}");
    assert_untouched(&place);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_quiet_installation_exports_itself_once_its_access_is_reserved() {
    use cairn_backup::installation_move::export as moving;
    use cairn_common::installation_move::{
        write_record, MovePhase, MoveRecord, Reservation, RECORD_VERSION,
    };
    use cairn_core::backup_coordination::move_exports::{ExportState, ExportStatus};
    use cairn_core::security::secret_store;
    use std::os::unix::fs::PermissionsExt;

    secret_store::open_for_test();
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    let quiet = |reservation| {
        write_record(
            &source.home,
            &MoveRecord {
                return_trip: None,
                version: RECORD_VERSION,
                destination: None,
                move_id: "move-1".into(),
                since_ms: 1,
                state: MovePhase::Quiet {
                    reservation,
                    build_id: None,
                    export: None,
                    choices: Default::default(),
                },
            },
        )
        .unwrap();
    };
    let start = || moving::start(&source.orch);
    let settled = || async {
        for _ in 0..1800 {
            let status = source.orch.backups.move_exports.status().unwrap();
            if status.state != ExportState::Running {
                return status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        panic!("the export did not settle");
    };
    let from = |status: &ExportStatus| {
        let exported = status
            .exported
            .as_ref()
            .unwrap_or_else(|| panic!("{status:?}"));
        (
            SnapshotSource {
                backend: Arc::new(FileBackend::confined(exported.path.clone())),
                prefix: String::new(),
                instance_id: exported.instance_id.clone(),
            },
            SnapshotId::parse(&exported.snapshot.snapshot_id).unwrap(),
        )
    };

    quiet(Reservation::Reserved);
    assert!(start().unwrap_err().contains("not quiet"));
    source.orch.quiesce.seal_as_moving();
    quiet(Reservation::Owed);
    assert!(start().unwrap_err().contains("Reserve this Mac's access"));
    assert_eq!(source.orch.backups.move_exports.status(), None);
    quiet(Reservation::Reserved);
    quiet_store(&source.home);

    std::fs::write(source.home.join("secrets.sealed"), "sealed").unwrap();
    let before = entries(&source.home);
    start().unwrap();
    let unmarked = settled().await;
    assert_eq!(unmarked.state, ExportState::Failed);
    assert!(unmarked.error.unwrap().contains("cannot be told"));
    drop(cairn_common::started_programs::mark(&source.home).unwrap());
    let started = start().unwrap();
    assert_eq!(started.state, ExportState::Running);
    assert_eq!(start().unwrap(), started, "a second start joins the first");
    assert!(moving::newest(&source.home).is_err(), "one is running");
    let first = settled().await;
    let (snapshot, first_id) = from(&first);
    let (move_id, approvable) = moving::newest(&source.home).unwrap();
    assert_eq!(move_id, "move-1");
    assert_eq!(approvable, first.exported.as_ref().unwrap().snapshot);
    let copy = moved_copy(&snapshot, &first_id).await.unwrap();
    assert_eq!(
        approvable, copy.snapshot,
        "the other machine reads the same digest"
    );
    secret_store::backend()
        .unwrap()
        .ensure_group("written-between-exports")
        .unwrap();
    let folder = moving::folder(&source.home);
    let mode = std::fs::metadata(&folder).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700);
    let mut with_export = before.clone();
    with_export.insert("backup-staging".into());
    assert_eq!(entries(&source.home), with_export);
    assert_eq!(
        entries(folder.parent().unwrap()).len(),
        1,
        "only the export is left in staging"
    );

    let root = tempfile::tempdir().unwrap();
    let place = target(root.path(), &source.jj);
    let report = restore(&snapshot, &first_id, &place).await.unwrap();
    assert_moved(&source, &place, &report).await;
    assert!(
        !place.home.join("secrets.sealed").exists(),
        "the sealed store travels only with the key packet"
    );

    start().unwrap();
    let (snapshot, second_id) = from(&settled().await);
    assert_ne!(first_id, second_id);
    assert_ne!(moving::newest(&source.home).unwrap().1, approvable);
    let later = moved_copy(&snapshot, &second_id)
        .await
        .unwrap()
        .secret_store;
    assert_eq!(later.key_id, copy.secret_store.key_id);
    assert!(later.epoch > copy.secret_store.epoch);
    assert_ne!(later.sha256, copy.secret_store.sha256);
    assert!(moved_copy(&snapshot, &first_id).await.is_err());

    git(
        &source.repo,
        &[
            "remote",
            "set-url",
            "disk",
            "https://user:token@example.com/app.git",
        ],
    );
    start().unwrap();
    let failed = settled().await;
    assert_eq!(failed.state, ExportState::Failed);
    assert!(failed.error.unwrap().contains("holds a credential"));
    assert!(
        moving::newest(&source.home).is_err(),
        "a failed export leaves nothing to approve"
    );
    assert_eq!(
        entries(&source.home),
        before,
        "a failed export leaves nothing"
    );

    let elsewhere = tempfile::tempdir().unwrap();
    let theirs = elsewhere.path().join("installation-move/theirs");
    std::fs::create_dir_all(theirs.parent().unwrap()).unwrap();
    std::fs::write(&theirs, "keep").unwrap();
    std::os::unix::fs::symlink(elsewhere.path(), source.home.join("backup-staging")).unwrap();
    start().unwrap();
    let linked = settled().await;
    assert_eq!(linked.state, ExportState::Failed);
    assert!(linked.error.unwrap().contains("is a link"));
    assert_eq!(std::fs::read_to_string(&theirs).unwrap(), "keep");
    assert_eq!(entries(theirs.parent().unwrap()).len(), 1);
}

fn manifest_of(folder: &Path, snapshot: &SnapshotId) -> PathBuf {
    let mut folders = vec![folder.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else if path.ends_with(Path::new(snapshot.as_str()).join("manifest.json")) {
                return path;
            }
        }
    }
    panic!("no manifest of {snapshot}");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_database_or_repository_swapped_under_its_own_id_is_never_placed() {
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    let transfer = tempfile::tempdir().unwrap();
    let transfer = transfer.path().canonicalize().unwrap();
    let export_into = |name: &str| {
        let folder = transfer.join(name);
        std::fs::create_dir(&folder).unwrap();
        let mut place = destination();
        place.target = DestinationTarget::Directory {
            path: folder.to_string_lossy().into_owned(),
        };
        let orch = &source.orch;
        async move {
            let (_cancel, cancelled) = watch::channel(false);
            let backend = Arc::new(FileBackend::confined(folder.clone()));
            let ctx = JobContext::with_backend(orch, backend, &place, cancelled)
                .await
                .unwrap();
            let request = PreflightRequest::default();
            let manifest = export(&ctx, None, &request, &secret_store()).await.unwrap();
            (folder, ctx.source(), manifest)
        }
    };
    let (approved, from, ours) = export_into("approved").await;
    let done = tempfile::tempdir().unwrap();
    let done = target(done.path(), &source.jj);
    restore(&from, &ours.snapshot_id, &done).await.unwrap();

    source
        .orch
        .db
        .local
        .execute("UPDATE projects SET name = 'swapped' WHERE id = 'app'", ())
        .await
        .unwrap();
    git(&source.repo, &["branch", "swapped"]);
    let (other, _, theirs) = export_into("other").await;
    send(&other, &approved);

    let app = |manifest: &cairn_storage::backup::manifest::MoveManifest| {
        let project = manifest.projects.iter().find(|project| project.id == "app");
        project.unwrap().snapshot.clone().unwrap()
    };
    for (mine, swapped, what) in [
        (
            ours.db_snapshot.clone(),
            theirs.db_snapshot.clone(),
            "the database",
        ),
        (app(&ours), app(&theirs), "app's repository"),
    ] {
        let at = manifest_of(&approved, &mine.snapshot_id);
        let original = std::fs::read(&at).unwrap();
        let forged = std::fs::read_to_string(manifest_of(&other, &swapped.snapshot_id)).unwrap();
        let mut forged: serde_json::Value = serde_json::from_str(&forged).unwrap();
        forged["snapshot_id"] = mine.snapshot_id.as_str().into();
        std::fs::write(&at, serde_json::to_vec(&forged).unwrap()).unwrap();

        let empty = tempfile::tempdir().unwrap();
        let nothing = target(empty.path(), &source.jj);
        let refusal = restore(&from, &ours.snapshot_id, &nothing)
            .await
            .unwrap_err();
        assert!(refusal.contains(what), "{refusal}");
        assert!(!nothing.home.exists() && !nothing.projects_root.unwrap().exists());
        let refusal = verify(&from, &ours.snapshot_id, &done).await.unwrap_err();
        assert!(refusal.contains(what), "{refusal}");
        std::fs::write(&at, original).unwrap();
    }
    verify(&from, &ours.snapshot_id, &done).await.unwrap();
}

#[cfg(unix)]
fn send(from: &Path, to: &Path) {
    let sent = std::process::Command::new("cp")
        .arg("-R")
        .arg(from.join("."))
        .arg(to)
        .status()
        .unwrap();
    assert!(sent.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn leaving_cairns_own_repository_behind_warns_of_open_work_that_cannot_go_on() {
    use cairn_core::projects::crud::bootstrap_local_workspace;

    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    let db = &source.orch.db.local;
    db.execute_script("DELETE FROM projects WHERE id IN ('home', 'workspace')")
        .await
        .unwrap();
    add_project(db, "workspace", &source.home, false, true).await;
    db.execute_script("UPDATE projects SET default_branch = 'main' WHERE id = 'workspace'")
        .await
        .unwrap();
    let request = PreflightRequest {
        leave_behind: ["workspace".to_string()].into(),
        ..Default::default()
    };
    let warned = || async {
        let audit = preflight(db, &source.home, None, &request).await.unwrap();
        assert_eq!(audit.blockers().count(), 0, "{:?}", audit.findings);
        audit.findings.iter().any(|finding| {
            finding.code == FindingCode::LeftBehind
                && finding
                    .detail
                    .contains("no agent can start in this project")
        })
    };
    assert!(!warned().await, "nothing is open");
    db.execute_script(
        "INSERT INTO jobs (id, project_id, status, branch, created_at, updated_at)
         VALUES ('open', 'workspace', 'running', 'agent/ws-1', 1, 1)",
    )
    .await
    .unwrap();
    assert!(warned().await);

    let transfer = tempfile::tempdir().unwrap();
    let bundle = transfer.path().canonicalize().unwrap();
    let mut folder = destination();
    folder.target = DestinationTarget::Directory {
        path: bundle.to_string_lossy().into_owned(),
    };
    let (_cancel, cancelled) = watch::channel(false);
    let backend = Arc::new(FileBackend::confined(bundle));
    let ctx = JobContext::with_backend(&source.orch, backend, &folder, cancelled)
        .await
        .unwrap();
    let manifest = export(&ctx, None, &request, &secret_store()).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let place = target(root.path(), &source.jj);
    restore(&ctx.source(), &manifest.snapshot_id, &place)
        .await
        .unwrap();
    assert!(!place.home.join(".git").exists());

    let arrived = LocalDb::open_unsynced_for_test(place.home.join("cairn.db"))
        .await
        .unwrap();
    let moved = orchestrator_on(arrived, &place.home, Some(&source.jj));
    let refusal = bootstrap_local_workspace(&moved).await.unwrap_err();
    assert!(
        refusal.contains("backing repository is missing"),
        "{refusal}"
    );
    moved
        .db
        .local
        .execute_script("UPDATE jobs SET status = 'complete' WHERE id = 'open'")
        .await
        .unwrap();
    bootstrap_local_workspace(&moved).await.unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_pause_that_fails_puts_the_record_back_and_stops_no_work() {
    use cairn_backup::installation_move::begin::{begin, BeginRequest};
    use cairn_backup::installation_move::BuildIdentity;
    use cairn_common::identity::VerificationMethod;
    use cairn_common::installation_move::{
        read_record, write_record, ExportChoices, MovePhase, MoveRecord, Reservation,
        SshDestination, RECORD_VERSION,
    };
    use cairn_core::security::secret_store;
    use cairn_core::security::security_key_acts::{
        test_mac_key::{desktop_operator, TestMacKey},
        DESKTOP_OPERATOR_CREDENTIAL_REF,
    };
    use cairn_db::storage::security_keys::SecurityKeyScope;
    use std::sync::atomic::{AtomicBool, Ordering};

    let store = secret_store::open_for_test();
    secret_store::backend()
        .unwrap()
        .ensure_group("paused")
        .unwrap();
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    let orch = &source.orch;
    let build = |commit| BuildIdentity::of("1.0.0", commit);
    let destination = SshDestination {
        target: "cairn@halo".into(),
        port: None,
    };
    let choices = ExportChoices {
        leave_behind: ["app".to_string()].into(),
        archive_path_chosen: false,
    };
    let request = || BeginRequest {
        destination: Some(destination.clone()),
        returning: false,
        choices: choices.clone(),
    };
    let asked = AtomicBool::new(false);
    let refuses_to_stop = || async {
        asked.store(true, Ordering::SeqCst);
        Err("an agent did not stop".to_string())
    };
    let state = || {
        read_record(&source.home)
            .unwrap()
            .map(|record| record.state)
    };

    let refusal = begin(orch, request(), build(None), "build", refuses_to_stop())
        .await
        .unwrap_err();
    assert!(refusal.contains("no approval key"), "{refusal}");
    assert!(refusal.contains("which commit"), "{refusal}");
    assert_eq!(state(), None);

    let installation = orch.anon_device_manager.device_id();
    let scope = SecurityKeyScope::new(&installation, DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap();
    let owner = desktop_operator(&installation, VerificationMethod::DeviceOwnerAuthentication);
    TestMacKey::new(32)
        .enroll(&orch.db.local, &scope, &owner)
        .await;
    let begin = |stop| begin(orch, request(), build(Some("commit")), "build", stop);
    let refusal = begin(refuses_to_stop()).await.unwrap_err();
    assert!(refusal.contains("renewals are not stopped"), "{refusal}");
    assert_eq!(state(), None, "an unsettled login takes the record back");
    assert!(!asked.load(Ordering::SeqCst), "no work was stopped");

    let record = |state| MoveRecord {
        return_trip: None,
        version: RECORD_VERSION,
        destination: None,
        move_id: "earlier".into(),
        since_ms: 1,
        state,
    };
    let quiet = MovePhase::Quiet {
        reservation: Reservation::Owed,
        build_id: None,
        export: None,
        choices: Default::default(),
    };
    write_record(store.path().parent().unwrap(), &record(quiet)).unwrap();
    write_record(&source.home, &record(MovePhase::Abandoned)).unwrap();
    let refusal = begin(refuses_to_stop()).await.unwrap_err();
    assert_eq!(refusal, "an agent did not stop");
    assert_eq!(state(), Some(MovePhase::Abandoned));
    assert!(!orch.quiesce.is_closed());

    let stops = async { Ok(orch.quiesce.close().unwrap()) };
    let move_id = cairn_backup::installation_move::begin::begin(
        orch,
        request(),
        build(Some("commit")),
        "build",
        stops,
    )
    .await
    .unwrap();
    let paused = read_record(&source.home).unwrap().unwrap();
    assert_eq!(paused.move_id, move_id);
    assert_eq!(paused.destination, Some(destination));
    assert_eq!(
        paused.state,
        MovePhase::Quiet {
            reservation: Reservation::Owed,
            build_id: Some("build".into()),
            export: None,
            choices,
        }
    );
    assert!(
        orch.quiesce.is_sealed(),
        "nothing starts before the restart"
    );
}

const ANTIGRAVITY: &str = "acc_agy";

fn add_every_kind_of_account(orch: &Orchestrator) {
    use cairn_core::credentials::{AccountOverrides, ApiProvider, ProviderAuth};

    let claude = serde_json::json!({
        "accessToken": "at-1", "refreshToken": "rt-1", "expiresAt": 4_102_444_800_000_i64,
    });
    let codex = serde_json::json!({ "auth_mode": "chatgpt", "tokens": {
        "id_token": "id", "access_token": "at", "refresh_token": "rt", "account_id": "one",
    } });
    for (provider, label, auth) in [
        (
            ApiProvider::Anthropic,
            "claude",
            ProviderAuth::ClaudeProfile {
                oauth: Some(claude.to_string()),
            },
        ),
        (
            ApiProvider::OpenAI,
            "codex",
            ProviderAuth::OAuthToken {
                value: codex.to_string(),
            },
        ),
        (
            ApiProvider::OpenRouter,
            "key",
            ProviderAuth::ApiKey {
                value: "sk-moved".into(),
            },
        ),
    ] {
        orch.add_account(provider, label.into(), auth, None)
            .unwrap();
    }
    orch.add_git_identity("lab".into(), "Lab".into(), "lab@example.com".into())
        .unwrap();
    orch.edit_provider_metadata(|metadata| {
        let mut away = metadata.store.accounts[0].clone();
        away.id = ANTIGRAVITY.into();
        away.api_provider = ApiProvider::Agy;
        away.auth = ProviderAuth::AgyProfile {
            host_id: "the machine it was signed in on".into(),
        };
        let chosen = metadata.store.accounts[0].id.clone();
        metadata.store.accounts.push(away);
        metadata.store.project_overrides.insert(
            "app".into(),
            AccountOverrides {
                anthropic_account_id: Some(chosen),
                ..Default::default()
            },
        );
        Ok(((), true))
    })
    .unwrap();
}

fn assert_accounts_arrived(
    from: &Orchestrator,
    home: &Path,
    opened: &cairn_secret_store::SealedFileStore,
) {
    use cairn_core::credentials::store::{
        read_provider_metadata, restore_provider_marker, update_provider_metadata,
    };
    use cairn_core::credentials::RoutedProvider;

    assert!(
        !home.join("credentials.yaml").exists(),
        "a waiting home gets no marker"
    );
    let kept = from.provider_metadata().unwrap().unwrap();
    let moved = read_provider_metadata(home).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&moved).unwrap(),
        serde_json::to_value(&kept).unwrap()
    );
    assert_eq!(moved.accounts.len(), 4);
    assert!(moved.git_identities.iter().any(|git| git.name == "Lab"));
    assert!(moved.project_overrides.contains_key("app"));
    let mut readable = 0;
    for account in &moved.accounts {
        let _ = account.auth.clone().try_map_secrets(|_, slot| {
            assert!(
                holds_a_value(opened, &slot),
                "{} is unreadable there",
                account.label
            );
            readable += 1;
            Ok::<_, std::convert::Infallible>(())
        });
    }
    assert_eq!(readable, 3, "Claude, Codex and the API key");

    let started = tempfile::tempdir().unwrap();
    let listed = "provider-accounts.yaml";
    std::fs::copy(home.join(listed), started.path().join(listed)).unwrap();
    assert!(restore_provider_marker(started.path()).unwrap());
    let marker = std::fs::read_to_string(started.path().join("credentials.yaml")).unwrap();
    assert_eq!(marker.trim(), "version: 3");
    let away = moved.accounts.iter().find(|a| a.id == ANTIGRAVITY).unwrap();
    assert!(away.signed_in_elsewhere());
    assert!(!moved.routed_account_is_available(RoutedProvider::Agy, None, ANTIGRAVITY, None, 1));
    update_provider_metadata(
        started.path(),
        || Err("the list is already there".into()),
        |metadata| {
            metadata.store.git_identities.clear();
            Ok(((), true))
        },
    )
    .unwrap();
    let saved = read_provider_metadata(started.path()).unwrap().unwrap();
    assert!(saved.accounts.iter().any(|a| a.id == ANTIGRAVITY));
    assert_eq!(saved.accounts.len(), 4);
}

// WHY: a test process keeps its secret store in a home of its own, and the logins there are drained
// against that home's record.
fn quiet_store(home: &Path) {
    use cairn_common::installation_move::{read_record, write_record};

    let store = cairn_core::security::secret_store::open_for_test().path();
    let record = read_record(home).unwrap().expect("a quiet home");
    write_record(store.parent().unwrap(), &record).unwrap();
}

async fn exported(source: &Source) -> cairn_core::backup_coordination::move_exports::Exported {
    use cairn_backup::installation_move::export::start;
    use cairn_core::backup_coordination::move_exports::ExportState;

    quiet_store(&source.home);

    source.orch.quiesce.seal_as_moving();
    drop(cairn_common::started_programs::mark(&source.home).unwrap());
    start(&source.orch).unwrap();
    loop {
        let status = source.orch.backups.move_exports.status().unwrap();
        if status.state != ExportState::Running {
            return status
                .exported
                .unwrap_or_else(|| panic!("{:?}", status.error));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn clearing_a_waiting_home_takes_only_what_the_move_placed_and_can_be_finished_later() {
    use cairn_backup::installation_move::export::prepare_folder;
    use cairn_backup::installation_move::target::{self, Clear, RestoreOrder};
    use cairn_common::installation_move::{
        ordinary_start_refusal, read_record, write_record, BoxOffer, MovePhase, MoveRecord,
        Reservation, RECORD_VERSION,
    };
    use std::cell::RefCell;

    cairn_core::security::secret_store::open_for_test();
    cairn_core::security::secret_store::backend()
        .unwrap()
        .ensure_group("cleared")
        .unwrap();
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    std::fs::write(source.home.join("provider-accounts.yaml"), "version: 3\n").unwrap();
    let archived = b"archived history".to_vec();
    FileContentStore::open(source.home.join("archive"))
        .put(&content_hash(&archived), &archived)
        .await
        .unwrap();
    let record = |state| MoveRecord {
        return_trip: None,
        version: RECORD_VERSION,
        destination: None,
        move_id: "move-1".into(),
        since_ms: 1,
        state,
    };
    let quiet = MovePhase::Quiet {
        reservation: Reservation::Reserved,
        build_id: None,
        export: None,
        choices: Default::default(),
    };
    write_record(&source.home, &record(quiet)).unwrap();
    let first = exported(&source).await;

    let root = tempfile::tempdir().unwrap();
    let place = target(root.path(), &source.jj);
    let home = place.home.clone();
    let projects = place.projects_root.clone().unwrap();
    let archive = home.parent().unwrap().join("kept-archive");
    let offer = BoxOffer {
        recipient_key: "key".into(),
        gui_certificate_pin: "pin".into(),
    };
    std::fs::create_dir_all(home.join("state")).unwrap();
    std::fs::write(home.join("no-colocated-executor"), "").unwrap();
    let before = entries(&home);
    let waiting = MovePhase::Incoming {
        offer: Some(offer.clone()),
        restored: None,
        clearing: false,
    };
    write_record(&home, &record(waiting.clone())).unwrap();
    let certificate = home.join("external-gui-tls");
    std::fs::create_dir(&certificate).unwrap();
    std::fs::write(certificate.join("identity-0.pem"), "pem").unwrap();
    send(&first.path, &prepare_folder(&home).unwrap());
    let order = RestoreOrder {
        move_id: "move-1".into(),
        instance_id: first.instance_id.clone(),
        snapshot: first.snapshot.clone(),
        repositories: BTreeMap::new(),
        projects_root: Some(projects.clone()),
        archive_path: Some(archive.clone()),
    };
    let restore_here = |order: &RestoreOrder| {
        let (home, order, jj) = (home.clone(), order.clone(), source.jj.clone());
        async move { target::restore(&home, order, jj).await }
    };
    let app = projects.join("app");

    let destroyed = RefCell::new(Vec::new());
    let clear = |move_id: &str, stop: Option<&str>| {
        target::clear(
            &home,
            &Clear {
                move_id,
                prepared: std::slice::from_ref(&certificate),
                destroy_key: &|offer: &BoxOffer| {
                    destroyed.borrow_mut().push(offer.clone());
                    Ok(())
                },
            },
            &mut |step| {
                if stop == Some(step) {
                    Err(format!("stopped after {step}"))
                } else {
                    Ok(())
                }
            },
        )
    };
    let ignored = || {
        std::fs::create_dir_all(app.join(".git/info")).unwrap();
        std::fs::write(app.join(".git/info/exclude"), ".env\n").unwrap();
        std::fs::write(app.join(".env"), "mine").unwrap();
        assert_eq!(git_stdout(&app, &["status", "--porcelain"]), "");
    };
    let env = app.join(".env");

    let stops_at = app.clone();
    let hook: PlaceHook = Arc::new(move |placed: &Path| {
        assert!(placed != stops_at, "the restore stops here");
    });
    let stopped = cairn_common::task::spawn(PLACE_HOOK.scope(hook, restore_here(&order))).await;
    assert!(stopped.unwrap_err().is_panic());
    ignored();
    for refusal in [
        restore_here(&order).await.unwrap_err(),
        clear("move-1", None).unwrap_err(),
    ] {
        assert!(
            refusal.contains("app has changed since it was restored"),
            "{refusal}"
        );
        assert!(env.is_file() && home.join(".host-move").is_dir());
        assert!(destroyed.borrow().is_empty());
    }
    std::fs::remove_file(&env).unwrap();

    restore_here(&order).await.unwrap();
    assert!(app.is_dir() && archive.is_dir() && home.join("shared.rs").is_file());
    let theirs = projects.join("theirs");
    std::fs::write(&theirs, "keep").unwrap();

    let kept = tempfile::tempdir().unwrap();
    send(&first.path, kept.path());
    source
        .orch
        .db
        .local
        .execute("UPDATE projects SET name = 'later' WHERE id = 'app'", ())
        .await
        .unwrap();
    let second = exported(&source).await;
    let later = RestoreOrder {
        snapshot: second.snapshot.clone(),
        ..order.clone()
    };
    let placed = home.join("state/move-placed.json");
    let aside = root.path().join("placed");
    let sent_again = |copy: &Path| {
        write_record(&home, &record(waiting.clone())).unwrap();
        send(copy, &prepare_folder(&home).unwrap());
    };
    sent_again(&second.path);
    let refusal = restore_here(&later).await.unwrap_err();
    assert!(
        refusal.contains(&first.snapshot.snapshot_id) && refusal.contains("never replaced"),
        "{refusal}"
    );
    assert_eq!(read_record(&home).unwrap().unwrap().state, waiting);
    sent_again(kept.path());
    std::fs::rename(&placed, &aside).unwrap();
    let refusal = restore_here(&order).await.unwrap_err();
    assert!(refusal.contains("of unknown origin"), "{refusal}");
    assert_eq!(read_record(&home).unwrap().unwrap().state, waiting);
    std::fs::rename(&aside, &placed).unwrap();
    let resumed = restore_here(&order).await.unwrap();
    assert_eq!(resumed.copy.snapshot, first.snapshot);

    let untouched = |why: &str| {
        let refusal = clear("move-1", None).unwrap_err();
        assert!(refusal.contains(why), "{refusal}");
        assert!(home.join("cairn.db").is_file() && archive.is_dir());
        assert!(destroyed.borrow().is_empty());
        assert!(matches!(
            read_record(&home).unwrap().unwrap().state,
            MovePhase::Incoming {
                clearing: false,
                ..
            }
        ));
    };
    assert!(clear("move-2", None).unwrap_err().contains("move-1"));
    let mine = app.join("mine.txt");
    std::fs::write(&mine, "mine").unwrap();
    untouched("app has changed since it was restored");
    std::fs::remove_file(&mine).unwrap();
    ignored();
    untouched("app has changed since it was restored");
    std::fs::remove_file(&env).unwrap();
    git(&app, &["branch", "mine"]);
    untouched("app has changed since it was restored");
    git(&app, &["branch", "-D", "mine"]);
    let aside = projects.join("aside");
    std::fs::rename(&app, &aside).unwrap();
    std::fs::create_dir(&app).unwrap();
    untouched("app is not the folder that was restored there");
    std::fs::remove_dir(&app).unwrap();
    std::fs::rename(&aside, &app).unwrap();
    let store = home.join("secrets.sealed");
    std::fs::write(&store, "arrived").unwrap();
    untouched("already arrived here");
    std::fs::remove_file(&store).unwrap();

    for step in [
        "marked",
        "restored",
        "copy",
        "prepared",
        "key",
        "placements",
    ] {
        let stopped = clear("move-1", Some(step)).unwrap_err();
        assert_eq!(stopped, format!("stopped after {step}"));
        assert!(ordinary_start_refusal(&home).is_some(), "after {step}");
        let refusal = restore_here(&order).await.unwrap_err();
        assert!(refusal.contains("being cleared"), "{refusal}");
    }
    assert_eq!(clear("move-1", None), Ok(true));
    assert_eq!(clear("move-1", None), Ok(false));
    assert_eq!(destroyed.borrow().first(), Some(&offer));
    assert!(!app.exists() && !archive.exists());
    assert_eq!(entries(&projects).len(), 1);
    assert_eq!(std::fs::read_to_string(&theirs).unwrap(), "keep");
    assert_eq!(entries(&home), before);
    assert!(entries(&home.join("state")).is_empty());
    assert_eq!(ordinary_start_refusal(&home), None);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_moved_installation_is_restored_confirmed_and_installed_on_the_other_machine() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use cairn_backup::installation_move::abandon::abandon;
    use cairn_backup::installation_move::approval::{approve, APPROVE_COMMAND};
    use cairn_backup::installation_move::export as moving;
    use cairn_backup::installation_move::going_back::{ask_back, lift, retire, OneUseKey, Retired};
    use cairn_backup::installation_move::release::{release, ReleaseRequest, Releasing};
    use cairn_backup::installation_move::target::{self, RestoreOrder};
    use cairn_backup::installation_move::BuildIdentity;
    use cairn_common::identity::VerificationMethod;
    use cairn_common::installation_move::{
        read_record, write_record, BoxOffer, MoveBinding, MoveDirection, MovePhase, MoveRecord,
        MoveTerms, Reservation, RECORD_VERSION, RELEASE_WINDOW_MS,
    };
    use cairn_core::backup_coordination::move_exports::ExportState;
    use cairn_core::security::secret_store;
    use cairn_core::security::security_key_acts::{
        now_ms, prepare_operator_act,
        test_mac_key::{desktop_operator, TestMacKey},
        IssuedChallenge, PresentedProof, Signer, DESKTOP_OPERATOR_CREDENTIAL_REF,
    };
    use cairn_db::storage::installation_moves::{self, MoveAct};
    use cairn_db::storage::security_keys::SecurityKeyScope;
    use cairn_secret_store::custody::MemoryCustody;
    use cairn_secret_store::handoff::{never_started_is_proved, RecipientKey};
    use cairn_secret_store::{SealedFileStore, SecretBackend as _, StoreState};
    use std::os::unix::fs::PermissionsExt;

    secret_store::open_for_test();
    secret_store::backend()
        .unwrap()
        .ensure_group("moved")
        .unwrap();
    if cairn_common::skip_ledger::skip_without_clones(&std::env::temp_dir()) {
        return;
    }
    let Some(source) = source().await else {
        return;
    };
    hold_a_commit(&source).await;
    let live = &source.orch.db.local;
    let installation = one(
        live,
        "SELECT device_id FROM anon_device WHERE singleton = 1",
    )
    .await;
    let scope = SecurityKeyScope::new(&installation, DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap();
    let mac = TestMacKey::new(31);
    let owner = desktop_operator(&installation, VerificationMethod::DeviceOwnerAuthentication);
    mac.enroll(live, &scope, &owner).await;
    add_every_kind_of_account(&source.orch);

    let record = |state| MoveRecord {
        return_trip: None,
        version: RECORD_VERSION,
        destination: None,
        move_id: "move-1".into(),
        since_ms: 1,
        state,
    };
    let quiet = MovePhase::Quiet {
        reservation: Reservation::Reserved,
        build_id: None,
        export: None,
        choices: Default::default(),
    };
    write_record(&source.home, &record(quiet)).unwrap();
    let exported = exported(&source).await;

    let root = tempfile::tempdir().unwrap();
    let place = target(root.path(), &source.jj);
    let home = place.home.clone();
    let key = RecipientKey::generate();
    let offer = BoxOffer {
        recipient_key: key.public().encode(),
        gui_certificate_pin: "c".repeat(64),
    };
    let wait = || {
        write_record(
            &home,
            &record(MovePhase::Incoming {
                offer: Some(offer.clone()),
                restored: None,
                clearing: false,
            }),
        )
        .unwrap();
        let folder = moving::prepare_folder(&home).unwrap();
        send(&exported.path, &folder);
        folder
    };
    let folder = wait();
    let order = RestoreOrder {
        move_id: "move-1".into(),
        instance_id: exported.instance_id.clone(),
        snapshot: exported.snapshot.clone(),
        repositories: BTreeMap::new(),
        projects_root: place.projects_root.clone(),
        archive_path: None,
    };
    let restore_here = |order: RestoreOrder| target::restore(&home, order, source.jj.clone());

    let mut other = order.clone();
    other.move_id = "move-2".into();
    let refusal = restore_here(other).await.unwrap_err();
    assert!(refusal.contains("not waiting for move move-2"), "{refusal}");
    let mut other = order.clone();
    other.snapshot.manifest_sha256 = "f".repeat(64);
    let refusal = restore_here(other).await.unwrap_err();
    assert!(refusal.contains("not the one that was sent"), "{refusal}");
    let mode = |mode| {
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    mode(0o750);
    let refusal = restore_here(order.clone()).await.unwrap_err();
    assert!(refusal.contains("its mode must be 0700"), "{refusal}");
    mode(0o700);
    assert!(!home.join("cairn.db").exists());

    let terms = MoveTerms {
        move_id: "move-1".into(),
        direction: MoveDirection::Outbound,
        target_name: "halo".into(),
        target_home: home.to_string_lossy().into_owned(),
        source_machine: cairn_core_base::account::device::machine_device_name(),
        source_home: source.orch.config_dir.to_string_lossy().into_owned(),
        offer: offer.clone(),
        ssh_host_key_fingerprints: vec!["SHA256:host".into()],
        release_by_ms: now_ms() + RELEASE_WINDOW_MS - 60_000,
        snapshot: exported.snapshot.clone(),
    };
    let desktop = desktop_operator(&installation, VerificationMethod::DesktopCredential);
    let approve_until = |release_by_ms| {
        let terms = MoveTerms {
            release_by_ms,
            ..terms.clone()
        };
        let (scope, desktop, mac, installation) = (&scope, &desktop, &mac, &installation);
        async move {
            let (challenge, _) = prepare_operator_act(
                live,
                scope,
                Signer::MacKey,
                desktop,
                APPROVE_COMMAND,
                |id, issued, expires| terms.encode(installation, id.as_str(), issued, expires),
            )
            .await
            .unwrap();
            let IssuedChallenge::MacKey(challenge) = challenge else {
                panic!("the Mac key was asked");
            };
            let signed = PresentedProof::MacKey(mac.answer(&challenge));
            approve(live, scope, &signed, desktop, &terms, false)
                .await
                .unwrap()
        }
    };
    let soon = now_ms() + 3_000;
    let expiring = approve_until(soon).await;
    let build = BuildIdentity::of("1.0.0", Some("commit"));
    let held_there = MemoryCustody::new();
    let confirm = |approval| target::confirm(&home, approval, &build, &held_there);
    let refusal = confirm(&expiring).await.unwrap_err();
    assert!(refusal.contains("No copy"), "{refusal}");

    let restored = restore_here(order.clone()).await.unwrap();
    assert_moved(&source, &place, &restored.report.unwrap()).await;
    assert_eq!(restored.copy.snapshot, exported.snapshot);
    assert_eq!(restored.copy.installation_id, installation);
    assert!(!folder.exists(), "the copy is removed once it is restored");
    let again = restore_here(order.clone()).await.unwrap();
    assert!(again.report.is_none());
    assert_eq!(again.copy, restored.copy);
    let mut newer = order.clone();
    newer.snapshot.snapshot_id = "20991229T120000Z-0a1b2c".into();
    let refusal = restore_here(newer).await.unwrap_err();
    assert!(refusal.contains("never replaced"), "{refusal}");

    wait();
    let resumed = restore_here(order).await.unwrap();
    assert!(
        resumed.report.is_some(),
        "a stop before the record is checked again"
    );
    assert_eq!(resumed.copy, restored.copy);

    while now_ms() <= soon {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let refusal = confirm(&expiring).await.unwrap_err();
    assert!(refusal.contains("has passed"), "{refusal}");
    let approval = approve_until(terms.release_by_ms).await;
    assert_eq!(
        approval.terms.snapshot, expiring.terms.snapshot,
        "the same copy is approved again without another export"
    );
    let another = tempfile::tempdir().unwrap();
    let other_key = Arc::new(MemoryCustody::new());
    SealedFileStore::open(
        another.path(),
        other_key.clone(),
        std::time::Duration::from_secs(10),
    )
    .ensure_group("another installation")
    .unwrap();
    let refusal = target::confirm(&home, &approval, &build, other_key.as_ref())
        .await
        .unwrap_err();
    assert!(
        refusal.contains("another Cairn installation") && refusal.contains("Don't delete it"),
        "{refusal}"
    );
    held_there.set_unavailable(Some("it is damaged"));
    let refusal = confirm(&approval).await.unwrap_err();
    assert!(
        refusal.contains("cannot be read: it is damaged"),
        "{refusal}"
    );
    held_there.set_unavailable(None);
    assert_eq!(
        installation_moves::unresolved_release(live).await.unwrap(),
        None
    );
    let confirmation = confirm(&approval).await.unwrap();
    let by = Releasing {
        scope: &scope,
        principal: desktop.principal(),
        appearance: &desktop,
    };
    let request = ReleaseRequest {
        offer: offer.clone(),
        confirmation,
    };
    let mut other_offer = request.clone();
    other_offer.offer.gui_certificate_pin = "d".repeat(64);
    let mut unconfirmed = request.clone();
    unconfirmed.confirmation.approval_sha256 = "0".repeat(64);
    let unnamed = BuildIdentity::of("1.0.0", None);
    let mut unnamed_there = request.clone();
    unnamed_there.confirmation.build = unnamed.clone();
    let other_build = BuildIdentity::of("1.0.1", Some("commit"));
    for (build, request, why) in [
        (&build, &other_offer, "not the ones that were approved"),
        (&build, &unconfirmed, "has not confirmed this approval"),
        (&other_build, &request, "same Cairn build"),
        (&unnamed, &unnamed_there, "same Cairn build"),
    ] {
        let refusal = release(&source.orch, &by, build, request)
            .await
            .err()
            .unwrap();
        assert!(refusal.contains(why), "{refusal}");
    }

    let kept = tempfile::tempdir().unwrap();
    send(&exported.path, kept.path());
    let stage_first_copy = || {
        send(kept.path(), &moving::prepare_folder(&source.home).unwrap());
        write_record(
            &source.home,
            &record(MovePhase::Quiet {
                reservation: Reservation::Reserved,
                build_id: None,
                export: Some(exported.snapshot.clone()),
                choices: Default::default(),
            }),
        )
        .unwrap();
    };
    moving::start(&source.orch).unwrap();
    let refusal = release(&source.orch, &by, &build, &request)
        .await
        .err()
        .unwrap();
    assert!(refusal.contains("still running"), "{refusal}");
    while source.orch.backups.move_exports.status().unwrap().state == ExportState::Running {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let refusal = release(&source.orch, &by, &build, &request)
        .await
        .err()
        .unwrap();
    assert!(
        refusal.contains("The approval is for snapshot"),
        "{refusal}"
    );
    assert_eq!(
        installation_moves::unresolved_release(live).await.unwrap(),
        None
    );

    stage_first_copy();
    let (abandoned, late) = tokio::join!(
        abandon(&source.orch, desktop.principal(), &desktop),
        release(&source.orch, &by, &build, &request),
    );
    abandoned.unwrap();
    let refusal = late.err().unwrap();
    assert!(refusal.contains("was abandoned"), "{refusal}");
    let state = || read_record(&source.home).unwrap().unwrap().state;
    assert_eq!(state(), MovePhase::Abandoned);
    stage_first_copy();
    let refusal = release(&source.orch, &by, &build, &request)
        .await
        .err()
        .unwrap();
    assert!(refusal.contains("has not been approved"), "{refusal}");

    let approval = approve_until(terms.release_by_ms).await;
    let request = ReleaseRequest {
        offer: offer.clone(),
        confirmation: confirm(&approval).await.unwrap(),
    };
    let is_released = || matches!(state(), MovePhase::Released { .. });
    let (released, late) = tokio::join!(release(&source.orch, &by, &build, &request), async {
        for _ in 0..30_000 {
            if is_released() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        abandon(&source.orch, desktop.principal(), &desktop).await
    });
    let install = released.unwrap_or_else(|refusal| panic!("{refusal}"));
    let refusal = late.unwrap_err();
    assert!(refusal.contains("can no longer be abandoned"), "{refusal}");

    let settled = || {
        let MovePhase::Released {
            packet,
            export_remains,
            ..
        } = state()
        else {
            panic!("{:?}", state());
        };
        assert!(!export_remains && !moving::folder(&source.home).exists());
        packet
    };
    let released_rows = || async {
        installation_moves::list(live, "move-1")
            .await
            .unwrap()
            .iter()
            .filter(|event| event.act == MoveAct::Released)
            .count()
    };
    let packet = settled();
    assert!(*packet == install.packet && install.approval == approval);
    let again = release(&source.orch, &by, &build, &request).await;
    assert!(again.is_ok_and(|again| again == install));
    assert_eq!(released_rows().await, 1);
    assert!(moving::start(&source.orch).is_err());

    live.execute("DROP TRIGGER installation_move_events_no_delete", ())
        .await
        .unwrap();
    live.execute(
        "DELETE FROM installation_move_events WHERE act = 'released'",
        (),
    )
    .await
    .unwrap();
    stage_first_copy();
    write_record(
        &source.home,
        &record(MovePhase::Released {
            packet,
            export_remains: true,
            way_back: None,
            other_side: cairn_common::installation_move::OtherSide::Unknown,
        }),
    )
    .unwrap();
    let again = release(&source.orch, &by, &build, &request).await;
    assert!(again.is_ok_and(|again| again == install));
    settled();
    assert_eq!(released_rows().await, 1, "the missing row is written");
    assert_eq!(
        installation_moves::unresolved_release(live)
            .await
            .unwrap()
            .as_deref(),
        Some("move-1")
    );

    let binding = MoveBinding {
        move_id: "move-1".into(),
        installation_id: installation.clone(),
        instance_id: exported.instance_id.clone(),
    };
    let moved_store = STANDARD.decode(&install.store).unwrap();
    let custody = Arc::new(MemoryCustody::new());

    let mut changed = install.clone();
    changed.store = STANDARD.encode(b"another store");
    let mut forged = install.clone();
    forged.approval.terms.target_name = "elsewhere".into();
    let mut other_move = install.clone();
    other_move.packet.binding.move_id = "move-2".into();
    for (order, why) in [
        (changed, "not the one the data key was released with"),
        (forged, "signature"),
        (other_move, "a different move"),
    ] {
        let refusal = target::install(&home, order, custody.as_ref(), &key)
            .await
            .unwrap_err();
        assert!(refusal.contains(why), "{refusal}");
        assert!(custody.key().is_none() && !home.join("secrets.sealed").exists());
        assert!(!target::is_installed(&home, "move-1").unwrap());
    }

    let before_install = read_record(&home).unwrap().unwrap();
    target::install(&home, install.clone(), custody.as_ref(), &key)
        .await
        .unwrap();
    let after_install = read_record(&home).unwrap().unwrap();
    write_record(&home, &before_install).unwrap();
    target::confirm(&home, &approval, &build, custody.as_ref())
        .await
        .expect("a stop after the key was placed keeps the move going");
    write_record(&home, &after_install).unwrap();
    assert!(target::is_installed(&home, "move-1").unwrap());
    assert!(!target::is_installed(&home, "move-2").unwrap());
    assert_eq!(
        read_record(&home).unwrap().unwrap().state,
        MovePhase::Installed {
            offer: offer.clone(),
            binding,
        }
    );
    assert_eq!(
        std::fs::read(home.join("secrets.sealed")).unwrap(),
        moved_store
    );
    let opened = SealedFileStore::open(&home, custody.clone(), std::time::Duration::from_secs(10));
    assert_eq!(opened.state(), StoreState::Ready);
    assert_accounts_arrived(&source.orch, &home, &opened);

    let db = LocalDb::open_unsynced_for_test(home.join("cairn.db"))
        .await
        .unwrap();
    let moves = installation_moves::list(&db, "move-1").await.unwrap();
    assert_eq!(moves.len(), 1);
    assert_eq!(moves[0].act, MoveAct::Installed);
    assert_eq!(
        moves[0].detail["approval"],
        serde_json::to_value(&approval).unwrap()
    );
    assert_eq!(
        installation_moves::unresolved_release(&db).await.unwrap(),
        None,
        "the new home can start"
    );
    let placed = home.join("state/move-placed.json");
    assert!(
        placed.is_file(),
        "kept until the home starts, for the way back"
    );
    target::note_started(&home, &db, &installation)
        .await
        .unwrap();
    assert!(placed.is_file());
    drop(db);
    let unstarted = home.with_file_name("unstarted");
    let copied = std::process::Command::new("cp")
        .arg("-Rp")
        .args([&home, &unstarted])
        .status()
        .unwrap();
    assert!(copied.success());
    let db = LocalDb::open_unsynced_for_test(home.join("cairn.db"))
        .await
        .unwrap();
    write_record(&home, &record(MovePhase::Arrived)).unwrap();
    for _ in 0..2 {
        target::note_started(&home, &db, &installation)
            .await
            .unwrap();
    }
    let acts: Vec<_> = installation_moves::list(&db, "move-1")
        .await
        .unwrap()
        .into_iter()
        .map(|event| event.act)
        .collect();
    assert_eq!(acts, [MoveAct::Installed, MoveAct::Started]);
    assert!(!placed.exists());

    let laptop = MemoryCustody::holding(custody.key().unwrap());
    let question = ask_back(&source.home).unwrap();
    assert!(ask_back(&source.home).unwrap() == question);
    let destroyed = std::sync::Mutex::new(Vec::new());
    let destroy = |fingerprint: &str| {
        destroyed.lock().unwrap().push(fingerprint.to_string());
        Ok(())
    };
    let one_use = OneUseKey {
        held: Some(&key),
        destroy: &destroy,
    };
    for put_back in [false, true] {
        if put_back {
            let before = read_record(&unstarted).unwrap().unwrap();
            assert!(matches!(before.state, MovePhase::Installed { .. }));
            write_record(&home, &before).unwrap();
        }
        let refusal = retire(&home, &db, &question, custody.as_ref(), &one_use)
            .await
            .unwrap_err();
        assert!(refusal.contains("already started here"), "{refusal}");
        assert!(custody.key().is_some() && destroyed.lock().unwrap().is_empty());
    }

    drop(db);
    std::fs::rename(&home, home.with_file_name("started")).unwrap();
    std::fs::rename(&unstarted, &home).unwrap();
    let db = LocalDb::open_unsynced_for_test(home.join("cairn.db"))
        .await
        .unwrap();
    let mut elsewhere = question.clone();
    elsewhere.claim.binding.instance_id = "another".into();
    elsewhere.packet.binding.instance_id = "another".into();
    let mut mixed = question.clone();
    mixed.packet.key_id = "k_other".into();
    let mut other_key = question.clone();
    other_key.claim.key_id = "k_other".into();
    other_key.packet.key_id = "k_other".into();
    let mut other_fingerprint = question.clone();
    other_fingerprint.packet.recipient_fingerprint = "0".repeat(64);
    for (order, why) in [
        (&elsewhere, "another installation"),
        (&mixed, "do not match"),
        (&other_fingerprint, "another machine's key"),
    ] {
        let refusal = retire(&home, &db, order, custody.as_ref(), &one_use)
            .await
            .unwrap_err();
        assert!(refusal.contains(why), "{refusal}");
    }
    assert!(custody.key().is_some() && destroyed.lock().unwrap().is_empty());
    let clear = || {
        target::clear(
            &home,
            &target::Clear {
                move_id: "move-1",
                prepared: &[],
                destroy_key: &|_| Ok(()),
            },
            &mut |_| Ok(()),
        )
    };
    let stops = OneUseKey {
        held: Some(&key),
        destroy: &|_| Err("stopped".into()),
    };
    retire(&home, &db, &question, custody.as_ref(), &stops)
        .await
        .unwrap_err();
    assert!(custody.key().is_none());
    for order in [&other_key, &other_fingerprint] {
        let refusal = retire(&home, &db, order, custody.as_ref(), &one_use)
            .await
            .unwrap_err();
        assert!(refusal.contains("a different question"), "{refusal}");
        assert!(destroyed.lock().unwrap().is_empty());
        assert!(clear().unwrap_err().contains("still has to destroy"));
    }
    let retired = retire(&home, &db, &question, custody.as_ref(), &one_use)
        .await
        .unwrap();
    let again = retire(&home, &db, &question, custody.as_ref(), &one_use)
        .await
        .unwrap();
    assert_eq!(again, retired);
    assert_eq!(
        *destroyed.lock().unwrap(),
        std::slice::from_ref(&install.packet.recipient_fingerprint)
    );
    assert_eq!(
        installation_moves::unresolved_release(&db)
            .await
            .unwrap()
            .as_deref(),
        Some("move-1"),
        "a retired home stays closed without its record"
    );
    write_record(
        &home,
        &record(MovePhase::Incoming {
            offer: Some(offer.clone()),
            restored: Some(Box::new(restored.copy.clone())),
            clearing: false,
        }),
    )
    .unwrap();
    let before_install = retire(&home, &db, &question, custody.as_ref(), &one_use)
        .await
        .unwrap();
    assert!(
        never_started_is_proved(&laptop, &question.claim, &before_install.answer).unwrap(),
        "the packet alone is enough to answer"
    );

    let forged = Retired {
        answer: "0".repeat(retired.answer.len()),
        ..retired.clone()
    };
    let refusal = lift(&source.home, live, &laptop, &forged)
        .await
        .unwrap_err();
    assert!(refusal.contains("does not prove"), "{refusal}");
    assert!(is_released());
    let mut asked = read_record(&source.home).unwrap().unwrap();
    lift(&source.home, live, &laptop, &retired).await.unwrap();
    assert_eq!(state(), MovePhase::Abandoned);
    let MovePhase::Released { export_remains, .. } = &mut asked.state else {
        panic!("{:?}", asked.state);
    };
    *export_remains = true;
    stage_first_copy();
    write_record(&source.home, &asked).unwrap();
    let refusal = release(&source.orch, &by, &build, &request)
        .await
        .err()
        .unwrap();
    assert!(refusal.contains("was taken back"), "{refusal}");
    for _ in 0..2 {
        lift(&source.home, live, &laptop, &retired).await.unwrap();
    }
    assert_eq!(state(), MovePhase::Abandoned);
    assert!(
        !moving::folder(&source.home).exists(),
        "the copy a stopped release left is gone"
    );
    let lifted = installation_moves::list(live, "move-1").await.unwrap();
    let lifted = lifted.iter().filter(|event| event.act == MoveAct::Lifted);
    assert_eq!(lifted.count(), 1);
    assert_eq!(
        installation_moves::unresolved_release(live).await.unwrap(),
        None
    );

    drop(db);
    assert_eq!(clear(), Ok(true));
    assert_eq!(read_record(&home).unwrap(), None);
    assert!(!home.join("cairn.db").exists() && !home.join("secrets.sealed").exists());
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
