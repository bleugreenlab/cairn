//! What a read costs with the per-store repository cache warm, against the
//! same read opening the store from nothing (the cache forgotten before each
//! call). Allocated bytes are counted by this binary's own allocator and are
//! deterministic enough to gate on; wall time is reported only.
//!
//! `cargo test -p cairn-vcs --test repo_cache_cost -- --nocapture` prints the
//! table.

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

/// A store whose index is a chain of segments, one transaction at a time, as a
/// long-lived store's is. Returns the first commit written.
fn build_store(path: &Path) -> String {
    futures::executor::block_on(async {
        let (_, mut repo) = Workspace::init_internal_git(&settings(), path)
            .await
            .unwrap();
        let root = repo.store().root_commit_id().clone();
        let tree = repo.store().get_commit(&root).unwrap().tree();
        let mut parent = root;
        let mut first = None;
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
                first.get_or_insert_with(|| parent.hex());
            }
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new("main"), RefTarget::normal(parent.clone()));
            repo = tx
                .commit(format!("transaction {transaction}"))
                .await
                .unwrap();
        }
        first.unwrap()
    })
}

/// Segments in the commit-index chain the store's head operation links to,
/// as jj loads it: the head segment and each parent it names.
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
    for (name, cold, warm) in &rows {
        assert!(
            warm.bytes_per_call * 50 <= cold.bytes_per_call,
            "{name}: warm {} bytes/call is more than a fiftieth of cold {}",
            warm.bytes_per_call,
            cold.bytes_per_call
        );
    }
}
