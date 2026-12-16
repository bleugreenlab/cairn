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

/// A commit on `parent` under bookmark `name`, written through a loader of
/// its own: the cached one never sees the write, as with another process.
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

/// A Git repository at `path` with one commit on `main`, returning it.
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

/// Many reads of an unchanged store open it once and load its index at most
/// once; names never load it at all.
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

/// A bookmark moved by another writer is the very next read's answer, and the
/// cached repository follows the new operation head.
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

/// A commit written behind the cache's back is read with the change ID its
/// writer recorded: the cached backend re-reads its metadata table on a miss
/// rather than importing the commit afresh.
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

/// A warm cache serves no answer for a split log, and answers from the merge
/// once a writer makes one.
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

    // A writer merges the log, as the next jj command would.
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

/// A store deleted and recreated at the same path is a different store: its
/// answers come from the new store's backend, never the old one's, and a
/// store that is gone fails as an uncached read does.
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

    // Replaced with no read in between, the way an inode can be reused.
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

/// Workspaces of one store share its entry, and a workspace's `.jj/repo`
/// pointer is followed on every read: retargeted in place, it reads the store
/// it names now; removed, it fails as an uncached read does.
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

    // A secondary workspace names the store through a relative pointer file.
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

    // Retargeted in place: the old store still exists and is unchanged.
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

/// An idle store gives up its index, then closes; past the cap, the least
/// recently used store is closed first.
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
