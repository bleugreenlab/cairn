use super::counters::{self, Counters};
use super::*;
use crate::tests::{
    command, conflicted_bookmark_fixture, fixture, init_jj_store, op_heads, runtime,
    split_operations,
};
use crate::{
    commit_stamp, load_repo_at_head, resolve_coordinate, settled_operation, SettledOperation,
};
use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::RefName;
use jj_lib::repo::Repo as _;

fn since(before: Counters, path: &Path) -> Counters {
    let after = counters::read(path);
    Counters {
        cold_opens: after.cold_opens - before.cold_opens,
        view_loads: after.view_loads - before.view_loads,
        index_loads: after.index_loads - before.index_loads,
    }
}

fn resolve(
    runtime: &tokio::runtime::Runtime,
    store: &Path,
    coordinate: &str,
) -> Result<String, CoordinateResolutionError> {
    runtime.block_on(resolve_coordinate(store, coordinate))
}

struct Written {
    commit: String,
    change: String,
    operation: String,
}

fn write_elsewhere(store: &Path, parent: &str, name: &str) -> Written {
    runtime().block_on(async {
        let workspace = crate::load_workspace(store).unwrap();
        let repo = workspace.repo_loader().load_at_head().await.unwrap();
        let parent = CommitId::try_from_hex(parent).unwrap();
        let tree = repo.store().get_commit(&parent).unwrap().tree();
        let mut tx = repo.start_transaction();
        let commit = tx
            .repo_mut()
            .new_commit(vec![parent], tree)
            .set_description(format!("{name} from another loader"))
            .write()
            .await
            .unwrap();
        tx.repo_mut()
            .set_local_bookmark_target(RefName::new(name), RefTarget::normal(commit.id().clone()));
        let repo = tx.commit(format!("move `{name}`")).await.unwrap();
        Written {
            commit: commit.id().hex(),
            change: commit.change_id().reverse_hex(),
            operation: repo.op_id().hex(),
        }
    })
}

fn project(path: &Path, body: &str) -> String {
    std::fs::create_dir_all(path).unwrap();
    let repo = path.to_str().unwrap();
    command("git", &["-C", repo, "init", "-q", "-b", "main"]);
    command(
        "git",
        &["-C", repo, "config", "user.email", "test@cairn.local"],
    );
    command("git", &["-C", repo, "config", "user.name", "Cairn Test"]);
    std::fs::write(path.join("f.txt"), format!("{body}\n")).unwrap();
    command("git", &["-C", repo, "add", "-A"]);
    command("git", &["-C", repo, "commit", "-qm", body]);
    command("git", &["-C", repo, "rev-parse", "HEAD"])
}

fn pack_count(git_dir: &Path) -> usize {
    std::fs::read_dir(git_dir.join("objects").join("pack"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "pack"))
        .count()
}

fn log_to(runtime: &tokio::runtime::Runtime, store: &Path, to: &str) -> crate::history::LogPage {
    runtime
        .block_on(crate::history::log(
            store,
            crate::history::LogQuery {
                to: to.to_string(),
                from: None,
                path: None,
                limit: 50,
                offset: 0,
            },
            Duration::from_secs(60),
        ))
        .unwrap_or_else(|error| panic!("log to {to}: {error}"))
}

#[test]
fn a_store_reopens_when_packs_outgrow_the_slot_map() {
    let dir = tempfile::tempdir().unwrap();
    let project_dir = dir.path().join("project");
    let first = project(&project_dir, "packs");
    let git_dir = project_dir.join(".git");
    let store = dir.path().join("store");
    init_jj_store(&store, &project_dir);
    let runtime = runtime();

    forget_cached_store(&store);
    assert_eq!(resolve(&runtime, &store, "main").unwrap(), first);
    log_to(&runtime, &store, &first);
    runtime
        .block_on(commit_stamp(&store, &first, None))
        .unwrap();
    let before = counters::read(&store);

    const PACKS: usize = 40;
    let mut last = first.clone();
    for _ in 0..PACKS {
        last = write_elsewhere(&store, &last, "main").commit;
        command(
            "git",
            &["-C", git_dir.to_str().unwrap(), "repack", "-d", "-q"],
        );
    }
    assert!(pack_count(&git_dir) >= PACKS, "each write is its own pack");

    for coordinate in [last.as_str(), "main"] {
        let resolved = resolve(&runtime, &store, coordinate)
            .unwrap_or_else(|error| panic!("resolve {coordinate}: {error}"));
        assert_eq!(resolved, last);
    }
    assert!(log_to(&runtime, &store, &last).entries.len() > PACKS);
    runtime
        .block_on(commit_stamp(&store, &last, Some(&first)))
        .unwrap_or_else(|error| panic!("stamp {last}: {error}"));
    assert!(since(before, &store).cold_opens >= 1);
}

#[test]
fn an_unchanged_pack_directory_never_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let project_dir = dir.path().join("project");
    let first = project(&project_dir, "loose");
    let store = dir.path().join("store");
    init_jj_store(&store, &project_dir);
    let runtime = runtime();

    forget_cached_store(&store);
    let before = counters::read(&store);
    for _ in 0..50 {
        assert_eq!(resolve(&runtime, &store, "main").unwrap(), first);
        assert_eq!(resolve(&runtime, &store, &first[..12]).unwrap(), first);
        runtime.block_on(load_repo_at_head(&store)).unwrap();
        log_to(&runtime, &store, &first);
    }
    assert_eq!(since(before, &store).cold_opens, 1);

    let written = write_elsewhere(&store, &first, "loose");
    assert_eq!(
        resolve(&runtime, &store, &written.commit).unwrap(),
        written.commit
    );
    assert_eq!(
        log_to(&runtime, &store, &written.commit).entries[0].commit_id,
        written.commit
    );
    assert_eq!(since(before, &store).cold_opens, 1);
}

fn retry_fixture(dir: &Path) -> (PathBuf, PathBuf) {
    let project_dir = dir.join("project");
    project(&project_dir, "retry");
    let store = dir.join("store");
    init_jj_store(&store, &project_dir);
    (store, project_dir.join(".git"))
}

fn add_pack(git_dir: &Path, n: usize) {
    let blob = git_dir.join(format!("blob-{n}"));
    std::fs::write(&blob, format!("blob {n}\n")).unwrap();
    let git = git_dir.to_str().unwrap();
    let id = command(
        "git",
        &["-C", git, "hash-object", "-w", blob.to_str().unwrap()],
    );
    // WHY: an incremental repack packs only reachable objects.
    command(
        "git",
        &["-C", git, "update-ref", &format!("refs/test/blob-{n}"), &id],
    );
    command("git", &["-C", git, "repack", "-d", "-q"]);
}

fn read_object_error() -> String {
    crate::error_chain(&jj_lib::backend::BackendError::ReadObject {
        object_type: "commit".to_string(),
        hash: "ab".repeat(20),
        source: Box::new(std::io::Error::other(
            "the slotmap turned out to be too small",
        )),
    })
}

fn object_not_found_error() -> String {
    crate::error_chain(&jj_lib::backend::BackendError::ObjectNotFound {
        object_type: "commit".to_string(),
        hash: "ab".repeat(20),
        source: Box::new(std::io::Error::other("no such object")),
    })
}

const MIMIC: &str = "Error when reading object abababab of type commit";

// WHY: pins jj-lib's wording of a failed object read; a jj bump that rewords it fails here instead
// of silently disabling the retry. MIMIC is caller text that merely repeats that wording and must
// never be classified.
#[test]
fn only_a_failed_object_read_is_retried_on_an_unchanged_store() {
    use crate::history::HistoryError;
    assert!(names_failed_object_read(&read_object_error()));
    assert!(is_failed_object_read(
        &CoordinateResolutionError::Repository(read_object_error())
    ));
    assert!(is_failed_object_read(&HistoryError::Repository(
        read_object_error()
    )));
    assert!(!is_failed_object_read(
        &CoordinateResolutionError::Repository(object_not_found_error())
    ));
    assert!(!is_failed_object_read(&CoordinateResolutionError::Absent {
        coordinate: MIMIC.to_string(),
        diagnostic: object_not_found_error(),
    }));
    assert!(!is_failed_object_read(&CoordinateResolutionError::Invalid(
        MIMIC.to_string()
    )));
    assert!(!is_failed_object_read(&HistoryError::PathAbsent {
        commit: "ab".repeat(20),
        path: MIMIC.to_string(),
    }));
    assert!(!is_failed_object_read(&HistoryError::UnknownCommit(
        MIMIC.to_string()
    )));
    assert!(!names_failed_object_read(
        "Error when reading object of type"
    ));
}

#[test]
fn a_request_that_mimics_a_failed_read_does_not_reopen_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let project_dir = dir.path().join("project");
    let first = project(&project_dir, "mimic");
    let store = dir.path().join("store");
    init_jj_store(&store, &project_dir);
    let runtime = runtime();
    assert_eq!(resolve(&runtime, &store, "main").unwrap(), first);
    let before = CACHE.holds(&store).unwrap();

    assert!(resolve(&runtime, &store, MIMIC).is_err());
    let missing = runtime.block_on(crate::history::annotate(
        &store,
        &first,
        &format!("{MIMIC}/f.txt"),
        1 << 20,
        Duration::from_secs(60),
    ));
    assert!(
        matches!(
            missing,
            Err(crate::history::HistoryError::PathAbsent { .. })
        ),
        "{missing:?}"
    );
    assert!(Arc::ptr_eq(&before, &CACHE.holds(&store).unwrap()));
}

#[test]
fn a_read_retries_once_only_when_the_store_moved() {
    use std::cell::{Cell, RefCell};
    let dir = tempfile::tempdir().unwrap();
    let (store, git_dir) = retry_fixture(dir.path());
    let held = || CACHE.holds(&store).expect("the store is cached");
    let packs = Cell::new(0);
    let moved = || {
        // WHY: ext4 and tmpfs advance a directory's mtime in ticks of a few milliseconds; a pack in
        // the same tick as the last reopen leaves the identity unchanged.
        std::thread::sleep(Duration::from_millis(25));
        packs.set(packs.get() + 1);
        add_pack(&git_dir, packs.get());
    };
    let refused = || CoordinateResolutionError::Repository("refused".to_string());
    let run = |answers: &dyn Fn(usize) -> Result<(), CoordinateResolutionError>| {
        let read = RefCell::new(Vec::new());
        let result = futures::executor::block_on(read_with_retry(&store, |store| {
            read.borrow_mut().push(store);
            std::future::ready(answers(read.borrow().len()))
        }));
        (result, read.into_inner())
    };

    let before = super::store(&store).unwrap();
    let (result, read) = run(&|_| Err(refused()));
    assert!(result.is_err());
    assert_eq!(read.len(), 1);
    assert!(Arc::ptr_eq(&before, &read[0]) && Arc::ptr_eq(&before, &held()));

    let (result, read) = run(&|attempt| {
        if attempt == 1 {
            moved();
            return Err(refused());
        }
        Ok(())
    });
    assert_eq!((result, read.len()), (Ok(()), 2));
    assert!(!Arc::ptr_eq(&read[0], &read[1]));
    assert!(Arc::ptr_eq(&read[1], &held()));

    let (result, read) = run(&|_| {
        moved();
        Err(refused())
    });
    assert!(result.is_err());
    assert_eq!(read.len(), 2);

    let (result, read) = run(&|attempt| {
        if attempt == 1 {
            return Err(CoordinateResolutionError::Repository(read_object_error()));
        }
        Ok(())
    });
    assert_eq!((result, read.len()), (Ok(()), 2));
    assert!(!Arc::ptr_eq(&read[0], &read[1]));

    let before = super::store(&store).unwrap();
    let (result, read) = run(&|_| {
        Err(CoordinateResolutionError::Absent {
            coordinate: "ab".repeat(20),
            diagnostic: object_not_found_error(),
        })
    });
    assert!(result.is_err());
    assert_eq!(read.len(), 1);
    assert!(Arc::ptr_eq(&before, &held()));

    let replacement = RefCell::new(None);
    let (result, read) = run(&|attempt| {
        if attempt == 1 {
            moved();
            *replacement.borrow_mut() = Some(super::store(&store).unwrap());
            return Err(refused());
        }
        Ok(())
    });
    let replacement = replacement.into_inner().unwrap();
    assert_eq!((result, read.len()), (Ok(()), 2));
    assert!(!Arc::ptr_eq(&read[0], &replacement));
    assert!(Arc::ptr_eq(&read[1], &replacement));
    assert!(Arc::ptr_eq(&replacement, &held()));

    let replacement = RefCell::new(None);
    let (result, read) = run(&|attempt| {
        if attempt == 1 {
            forget_cached_store(&store);
            *replacement.borrow_mut() = Some(super::store(&store).unwrap());
            return Err(CoordinateResolutionError::Repository(read_object_error()));
        }
        Ok(())
    });
    let replacement = replacement.into_inner().unwrap();
    assert_eq!((result, read.len()), (Ok(()), 2));
    assert!(Arc::ptr_eq(&read[1], &replacement));
    assert!(Arc::ptr_eq(&replacement, &held()));
}

#[test]
fn an_unchanged_store_is_opened_once_and_names_never_load_the_index() {
    let (dir, commit, _, _) = fixture();
    let store = dir.path();
    let runtime = runtime();
    forget_cached_store(store);
    let before = counters::read(store);

    let main = resolve(&runtime, store, "main").unwrap();
    for _ in 0..50 {
        assert_eq!(resolve(&runtime, store, "feature").unwrap(), commit);
        assert_eq!(resolve(&runtime, store, "main").unwrap(), main);
    }
    assert_eq!(
        since(before, store),
        Counters {
            cold_opens: 1,
            view_loads: 1,
            index_loads: 0,
        }
    );

    for _ in 0..50 {
        assert_eq!(resolve(&runtime, store, &commit[..12]).unwrap(), commit);
        runtime.block_on(load_repo_at_head(store)).unwrap();
        assert!(crate::local_bookmark_targets(store, "feature").is_ok());
    }
    assert_eq!(
        since(before, store),
        Counters {
            cold_opens: 1,
            view_loads: 1,
            index_loads: 1,
        }
    );
}

#[test]
fn a_write_from_another_loader_is_seen_by_the_next_read() {
    let (dir, commit, _, _) = fixture();
    let store = dir.path();
    let runtime = runtime();
    assert_eq!(resolve(&runtime, store, "feature").unwrap(), commit);
    runtime.block_on(load_repo_at_head(store)).unwrap();

    let written = write_elsewhere(store, &commit, "feature");
    assert_eq!(resolve(&runtime, store, "feature").unwrap(), written.commit);
    let repo = runtime.block_on(load_repo_at_head(store)).unwrap();
    assert_eq!(repo.op_id().hex(), written.operation);
    assert_eq!(op_heads(store), vec![written.operation]);
}

#[test]
fn a_commit_another_loader_wrote_reads_with_the_writers_change_id() {
    let (dir, commit, _, _) = fixture();
    let store = dir.path();
    let runtime = runtime();
    runtime.block_on(load_repo_at_head(store)).unwrap();
    assert_eq!(resolve(&runtime, store, "feature").unwrap(), commit);

    let written = write_elsewhere(store, &commit, "elsewhere");
    let stamp = runtime
        .block_on(commit_stamp(store, &written.commit, Some(&commit)))
        .unwrap();
    assert_eq!(stamp.contains, Some(true));
    assert_eq!(
        resolve(&runtime, store, &written.commit[..12]).unwrap(),
        written.commit
    );
    let repo = runtime.block_on(load_repo_at_head(store)).unwrap();
    let change = repo
        .store()
        .get_commit(&CommitId::try_from_hex(&written.commit).unwrap())
        .unwrap()
        .change_id()
        .reverse_hex();
    assert_eq!(change, written.change);
}

#[test]
fn a_warm_cache_refuses_a_split_log_and_answers_once_it_is_merged() {
    let (_dir, store, local, _) = conflicted_bookmark_fixture();
    let runtime = runtime();
    assert_eq!(resolve(&runtime, &store, "keep-l").unwrap(), local);
    runtime.block_on(load_repo_at_head(&store)).unwrap();

    let (left, right) = split_operations(&store, &local);
    let heads = op_heads(&store);
    assert_eq!(heads.len(), 2, "fixture must have concurrent operations");
    assert_eq!(
        resolve(&runtime, &store, "keep-l"),
        Err(CoordinateResolutionError::Unsettled {
            heads: heads.clone()
        })
    );
    assert!(matches!(
        runtime.block_on(load_repo_at_head(&store)),
        Err(CoordinateResolutionError::Unsettled { .. })
    ));
    assert_eq!(
        settled_operation(&store).unwrap(),
        SettledOperation::Split(heads.clone())
    );
    assert_eq!(op_heads(&store), heads, "reads merged nothing");

    // WHY: loading at head through a writer's workspace merges the split log, as the next jj
    // command would.
    let merged = runtime.block_on(async {
        let workspace = crate::load_workspace(&store).unwrap();
        let repo = workspace.repo_loader().load_at_head().await.unwrap();
        repo.op_id().hex()
    });
    assert_eq!(op_heads(&store), vec![merged.clone()]);
    assert_eq!(resolve(&runtime, &store, "left").unwrap(), left);
    assert_eq!(resolve(&runtime, &store, "right").unwrap(), right);
    assert_eq!(resolve(&runtime, &store, "keep-l").unwrap(), local);
    assert_eq!(
        runtime
            .block_on(load_repo_at_head(&store))
            .unwrap()
            .op_id()
            .hex(),
        merged
    );
}

#[test]
fn a_store_recreated_at_the_same_path_is_reopened() {
    let dir = tempfile::tempdir().unwrap();
    let first = project(&dir.path().join("first"), "first");
    let second = project(&dir.path().join("second"), "second");
    let store = dir.path().join("store");
    let runtime = runtime();

    init_jj_store(&store, &dir.path().join("first"));
    assert_eq!(resolve(&runtime, &store, "main").unwrap(), first);
    runtime
        .block_on(commit_stamp(&store, &first, None))
        .unwrap();

    // WHY: no read between removal and recreation, as when the filesystem reuses the inode.
    std::fs::remove_dir_all(&store).unwrap();
    init_jj_store(&store, &dir.path().join("second"));
    assert_eq!(resolve(&runtime, &store, "main").unwrap(), second);
    runtime
        .block_on(commit_stamp(&store, &second, None))
        .unwrap();
    assert!(
        runtime
            .block_on(commit_stamp(&store, &first, None))
            .is_err(),
        "the old store's backend answered for the new one"
    );

    std::fs::remove_dir_all(&store).unwrap();
    assert!(matches!(
        resolve(&runtime, &store, "main"),
        Err(CoordinateResolutionError::Repository(_))
    ));
    assert!(settled_operation(&store).is_err());
}

#[test]
fn workspaces_share_their_store_and_a_retargeted_pointer_is_followed() {
    let dir = tempfile::tempdir().unwrap();
    let first = project(&dir.path().join("first"), "first");
    let second = project(&dir.path().join("second"), "second");
    let first_store = dir.path().join("first-store");
    let second_store = dir.path().join("second-store");
    init_jj_store(&first_store, &dir.path().join("first"));
    init_jj_store(&second_store, &dir.path().join("second"));
    let runtime = runtime();

    let secondary = dir.path().join("secondary");
    std::fs::create_dir_all(secondary.join(".jj")).unwrap();
    std::fs::write(secondary.join(".jj/repo"), "../../first-store/.jj/repo").unwrap();

    forget_cached_store(&first_store);
    let before = counters::read(&first_store);
    assert_eq!(resolve(&runtime, &first_store, "main").unwrap(), first);
    assert_eq!(resolve(&runtime, &secondary, "main").unwrap(), first);
    assert_eq!(
        since(before, &secondary).cold_opens,
        1,
        "the workspaces share one open store"
    );

    assert_eq!(resolve(&runtime, &second_store, "main").unwrap(), second);
    std::fs::write(secondary.join(".jj/repo"), "../../second-store/.jj/repo").unwrap();
    assert_eq!(resolve(&runtime, &secondary, "main").unwrap(), second);

    std::fs::remove_file(secondary.join(".jj/repo")).unwrap();
    assert!(matches!(
        resolve(&runtime, &secondary, "main"),
        Err(CoordinateResolutionError::Repository(_))
    ));
    assert_eq!(resolve(&runtime, &first_store, "main").unwrap(), first);
}

#[test]
fn idle_stores_release_their_index_then_close_and_the_cap_evicts_the_least_recent() {
    let dir = tempfile::tempdir().unwrap();
    project(&dir.path().join("project"), "bounds");
    let stores: Vec<PathBuf> = (0..3)
        .map(|n| {
            let store = dir.path().join(format!("store-{n}"));
            init_jj_store(&store, &dir.path().join("project"));
            store
        })
        .collect();
    let cache = RepoCache::new(2);
    let holds_index = |path: &Path| {
        cache.holds(path).is_some_and(|store| {
            store
                .settled
                .try_lock()
                .is_some_and(|slot| slot.as_ref().is_some_and(|settled| settled.repo.is_some()))
        })
    };

    futures::executor::block_on(cache.settled_repo(&stores[0])).unwrap();
    assert!(holds_index(&stores[0]));

    cache.advance(RELEASE_INDEX_AFTER + SWEEP_EVERY);
    cache.store(&stores[1]).unwrap();
    assert!(cache.holds(&stores[0]).is_some(), "still open");
    assert!(!holds_index(&stores[0]), "its index is released");

    cache.advance(EVICT_AFTER);
    cache.store(&stores[1]).unwrap();
    assert!(cache.holds(&stores[0]).is_none(), "closed once idle");

    cache.advance(Duration::from_secs(1));
    cache.store(&stores[0]).unwrap();
    cache.advance(Duration::from_secs(1));
    cache.store(&stores[2]).unwrap();
    assert!(cache.holds(&stores[1]).is_none(), "the least recent closes");
    assert!(cache.holds(&stores[0]).is_some());
    assert!(cache.holds(&stores[2]).is_some());
}
