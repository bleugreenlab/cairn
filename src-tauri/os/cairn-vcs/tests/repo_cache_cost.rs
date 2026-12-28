use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::RefName;
use jj_lib::repo::Repo as _;
use jj_lib::settings::UserSettings;
use jj_lib::workspace::Workspace;

struct Counting;

static ALLOCATED: AtomicU64 = AtomicU64::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATED.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const TRANSACTIONS: usize = 200;
const COMMITS_PER_TRANSACTION: usize = 10;
const COLD_CALLS: usize = 40;
const WARM_CALLS: usize = 200;

fn settings() -> UserSettings {
    let mut layer = ConfigLayer::empty(ConfigSource::Repo);
    for (key, value) in [
        ("user.name", "Cairn Test"),
        ("user.email", "test@cairn.local"),
    ] {
        layer.set_value(key, value).unwrap();
    }
    let mut config = StackedConfig::with_defaults();
    config.add_layer(layer);
    UserSettings::from_config(config).unwrap()
}

fn build_store(path: &Path) -> String {
    futures::executor::block_on(async {
        let (_, mut repo) = Workspace::init_colocated_git(&settings(), path)
            .await
            .unwrap();
        let root = repo.store().root_commit_id().clone();
        let tree = repo.store().get_commit(&root).unwrap().tree();
        let mut parent = root;
        let mut first: Option<jj_lib::backend::CommitId> = None;
        for transaction in 0..TRANSACTIONS {
            let mut tx = repo.start_transaction();
            for n in 0..COMMITS_PER_TRANSACTION {
                let commit = tx
                    .repo_mut()
                    .new_commit(vec![parent.clone()], tree.clone())
                    .set_description(format!("commit {transaction}.{n}"))
                    .write()
                    .await
                    .unwrap();
                parent = commit.id().clone();
                first.get_or_insert_with(|| parent.clone());
            }
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new("main"), RefTarget::normal(parent.clone()));
            if transaction == TRANSACTIONS - 1 {
                tx.repo_mut().set_remote_bookmark(
                    RefName::new("main")
                        .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                    jj_lib::op_store::RemoteRef {
                        target: RefTarget::normal(first.clone().unwrap()),
                        state: jj_lib::op_store::RemoteRefState::Tracked,
                    },
                );
            }
            repo = tx
                .commit(format!("transaction {transaction}"))
                .await
                .unwrap();
        }
        first.unwrap().hex()
    })
}

fn head_index_segments(store: &Path) -> usize {
    futures::executor::block_on(async {
        let workspace = Workspace::load(
            &settings(),
            store,
            &jj_lib::repo::StoreFactories::default(),
            &jj_lib::workspace::default_working_copy_factories(),
        )
        .unwrap();
        let repo = workspace.repo_loader().load_at_head().await.unwrap();
        let index: &dyn std::any::Any = repo.readonly_index();
        index
            .downcast_ref::<jj_lib::default_index::DefaultReadonlyIndex>()
            .expect("the default index store")
            .stats()
            .commit_levels
            .len()
    })
}

struct Cost {
    bytes_per_call: u64,
    time_per_call: Duration,
}

fn measure(calls: usize, cold: bool, store: &Path, mut read: impl FnMut()) -> Cost {
    let mut bytes = 0;
    let mut time = Duration::ZERO;
    for _ in 0..calls {
        if cold {
            cairn_vcs::forget_cached_store(store);
        }
        let before = ALLOCATED.load(Ordering::Relaxed);
        let started = Instant::now();
        read();
        time += started.elapsed();
        bytes += ALLOCATED.load(Ordering::Relaxed) - before;
    }
    Cost {
        bytes_per_call: bytes / calls as u64,
        time_per_call: time / calls as u32,
    }
}

const IMPORTED_COMMITS: usize = 20_000;

fn build_large_store(path: &Path) -> (String, String) {
    futures::executor::block_on(async {
        Workspace::init_colocated_git(&settings(), path)
            .await
            .unwrap();
    });
    let mut stream = String::new();
    for n in 1..=IMPORTED_COMMITS {
        let message = format!("commit {n}");
        stream.push_str(&format!(
            "commit refs/heads/main\nmark :{n}\ncommitter Cairn Test <test@cairn.local> {} +0000\ndata {}\n{message}\n",
            1_700_000_000 + n,
            message.len()
        ));
    }
    let git = |args: &[&str], input: &str| {
        use std::io::Write as _;
        let mut child = cairn_platform::env::git()
            .current_dir(path)
            .args(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "git {args:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["fast-import", "--quiet"], &stream);
    let tip = git(&["rev-parse", "main"], "");
    let first = git(&["rev-list", "--max-parents=0", "main"], "");
    commit_with(path, |repo| {
        let id = jj_lib::backend::CommitId::try_from_hex(&tip).unwrap();
        let commit = repo.store().get_commit(&id).unwrap();
        futures::executor::block_on(repo.add_head(&commit)).unwrap();
        repo.set_local_bookmark_target(RefName::new("main"), RefTarget::normal(id));
    });
    (first, tip)
}

fn commit_with(store: &Path, change: impl FnOnce(&mut jj_lib::repo::MutableRepo)) {
    let workspace = Workspace::load(
        &settings(),
        store,
        &jj_lib::repo::StoreFactories::default(),
        &jj_lib::workspace::default_working_copy_factories(),
    )
    .unwrap();
    let repo = futures::executor::block_on(workspace.repo_loader().load_at_head()).unwrap();
    let mut tx = repo.start_transaction();
    change(tx.repo_mut());
    futures::executor::block_on(tx.commit("change")).unwrap();
}

fn largest_file(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap())
        .filter(std::fs::Metadata::is_file)
        .map(|metadata| metadata.len())
        .max()
        .unwrap()
}

#[cfg(unix)]
#[test]
fn reopening_or_advancing_a_store_copies_neither_its_metadata_table_nor_its_index() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path();
    let (first, tip) = build_large_store(store);
    let table = largest_file(&store.join(".jj/repo/store/extra"));
    let index = largest_file(&store.join(".jj/repo/index/segments"));
    assert!(
        table.min(index) > 512 * 1024,
        "table {table} and index {index} are too small to tell a copy from other work"
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let read = || {
        let stamp = runtime
            .block_on(cairn_vcs::commit_stamp(store, &tip, Some(&first)))
            .unwrap();
        assert_eq!(stamp.contains, Some(true));
    };
    let mut costs = Vec::new();
    let mut cost = |what: &'static str, bound: u64| {
        let cost = measure(1, false, store, read);
        println!(
            "{what}: {} bytes in {:?} (table {table}, index {index})",
            cost.bytes_per_call, cost.time_per_call
        );
        costs.push((what, cost.bytes_per_call, bound));
    };
    read();

    commit_with(store, |repo| {
        repo.set_local_bookmark_target(
            RefName::new("advanced"),
            RefTarget::normal(jj_lib::backend::CommitId::try_from_hex(&first).unwrap()),
        );
    });
    cost("after an operation advance", index);

    let pack = cairn_vcs::jj::store_git_dir(store)
        .unwrap()
        .join("objects/pack/landed.keep");
    std::fs::write(&pack, "").unwrap();
    cost("after a pack-directory change", table.min(index));

    cairn_vcs::forget_cached_store(store);
    cost("after a cold open", table.min(index));
    for (what, bytes, bound) in costs {
        assert!(
            bytes < bound,
            "{what} a read allocated {bytes} bytes, at least the {bound} of a segment it must not copy"
        );
    }
}

#[test]
fn a_warm_read_allocates_a_fiftieth_of_a_cold_one() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path();
    let first = build_store(store);
    let segments = head_index_segments(store);
    assert!(
        segments > 1,
        "the head operation's index is one segment; the cost is not representative"
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let resolve = || {
        runtime
            .block_on(cairn_vcs::resolve_coordinate(store, "main"))
            .unwrap();
    };
    let merge_base = || {
        let base = runtime
            .block_on(cairn_vcs::merge_base(store, "main", &first))
            .unwrap();
        assert_eq!(base.base, first);
    };

    let mut rows = Vec::new();
    for (name, read) in [
        ("resolve_coordinate(\"main\")", &resolve as &dyn Fn()),
        ("merge_base (index)", &merge_base as &dyn Fn()),
    ] {
        let cold = measure(COLD_CALLS, true, store, read);
        read();
        let warm = measure(WARM_CALLS, false, store, read);
        rows.push((name, cold, warm));
    }

    let resolve_main = || {
        runtime
            .block_on(cairn_vcs::resolve_coordinate(store, "main"))
            .unwrap()
    };
    let local = resolve_main();
    assert_ne!(local, first);
    let config_path = cairn_vcs::jj::store_git_dir(store).unwrap().join("config");
    let original = std::fs::read_to_string(&config_path).unwrap();
    let config = |remote: &str| {
        std::fs::write(
            &config_path,
            format!("{original}\n[remote \"{remote}\"]\n    url = ../upstream\n"),
        )
        .unwrap();
    };
    let marker = store
        .join(".jj")
        .join("cairn-origin-authoritative-branches");
    config("origin");
    assert_eq!(resolve_main(), local);
    std::fs::write(&marker, "main\n").unwrap();
    assert_eq!(resolve_main(), first);
    std::fs::write(&marker, "none\n").unwrap();
    assert_eq!(resolve_main(), local);
    std::fs::write(&marker, "main\n").unwrap();
    config("backup");
    assert_eq!(resolve_main(), local);
    config("origin");
    assert_eq!(resolve_main(), first);

    let resolve_origin = || assert_eq!(resolve_main(), first);
    let cold = measure(COLD_CALLS, true, store, resolve_origin);
    resolve_origin();
    let warm = measure(WARM_CALLS, false, store, resolve_origin);
    rows.push(("resolve_coordinate (origin authority)", cold, warm));
    std::fs::remove_file(marker).unwrap();
    assert_eq!(resolve_main(), local);

    println!(
        "\n{} commits in {TRANSACTIONS} operations; the head's index chain has {segments} segments",
        TRANSACTIONS * COMMITS_PER_TRANSACTION
    );
    println!("| read | cold bytes/call | warm bytes/call | cold time/call | warm time/call |");
    println!("|---|---:|---:|---:|---:|");
    for (name, cold, warm) in &rows {
        println!(
            "| {name} | {} | {} | {:?} | {:?} |",
            cold.bytes_per_call, warm.bytes_per_call, cold.time_per_call, warm.time_per_call
        );
    }
    // WHY: allocated bytes are deterministic enough to gate on; wall time varies by host, so it is
    // only printed.
    for (name, cold, warm) in &rows {
        assert!(
            warm.bytes_per_call * 50 <= cold.bytes_per_call,
            "{name}: warm {} bytes/call is more than a fiftieth of cold {}",
            warm.bytes_per_call,
            cold.bytes_per_call
        );
    }
}
