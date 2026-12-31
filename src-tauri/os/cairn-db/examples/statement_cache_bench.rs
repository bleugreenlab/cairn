use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use std::time::Instant;

use cairn_db::storage::{LocalDb, MigrationRunner, TrackedConnection, TURSO_MIGRATIONS};

struct CountingAllocator;

static LIVE_BYTES: AtomicIsize = AtomicIsize::new(0);
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

const RUNS: usize = 5_000;
const WARMUP: usize = 200;
const RETAINED: usize = 100;

const STATEMENTS: [(&str, &str); 5] = [
    ("point", "SELECT id FROM issues WHERE id = ?1"),
    ("star", "SELECT * FROM jobs WHERE id = ?1"),
    (
        "join",
        "SELECT e.id, i.id FROM executions e JOIN issues i ON i.id = e.issue_id WHERE e.id = ?1",
    ),
    (
        "nested",
        "SELECT j.id, (SELECT count(*) FROM runs r WHERE r.job_id = j.id),
                EXISTS (SELECT 1 FROM jobs c WHERE c.parent_job_id = j.id)
         FROM jobs j JOIN executions e ON e.id = j.execution_id WHERE j.id = ?1",
    ),
    ("update", "UPDATE jobs SET status = status WHERE id = ?1"),
];

async fn run(conn: &TrackedConnection, sql: &str) {
    let mut rows = conn.query(sql, ("absent",)).await.unwrap();
    while rows.next().await.unwrap().is_some() {}
}

fn variant(sql: &str, n: usize) -> String {
    format!("{sql} /* {n:06} */")
}

async fn measure(conn: &TrackedConnection, texts: &[String]) -> (f64, f64) {
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);
    let started = Instant::now();
    for text in texts {
        run(conn, text).await;
    }
    let runs = texts.len() as f64;
    (
        started.elapsed().as_secs_f64() * 1e6 / runs,
        (ALLOCATIONS.load(Ordering::Relaxed) - allocations) as f64 / runs,
    )
}

#[tokio::main]
async fn main() {
    let Some(path) = std::env::args().nth(1).map(PathBuf::from) else {
        eprintln!("usage: statement_cache_bench NEW_DATABASE.db");
        std::process::exit(2);
    };
    assert!(!path.exists(), "the benchmark database must not exist yet");
    let db = LocalDb::open(&path).await.unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();

    for (name, sql) in STATEMENTS {
        let conn = db.connect().await.unwrap();
        let one_off: Vec<String> = (0..RUNS).map(|n| variant(sql, n)).collect();
        let repeated = vec![variant(sql, RUNS); RUNS];
        measure(&conn, &one_off[..WARMUP]).await;
        let (compiled_us, compiled_allocations) = measure(&conn, &one_off[WARMUP..]).await;
        measure(&conn, &repeated[..WARMUP]).await;
        let (cached_us, cached_allocations) = measure(&conn, &repeated).await;
        drop(conn);

        let conn = db.connect().await.unwrap();
        run(&conn, sql).await;
        let live = LIVE_BYTES.load(Ordering::Relaxed);
        for text in &one_off[..RETAINED] {
            run(&conn, text).await;
            run(&conn, text).await;
        }
        let retained = (LIVE_BYTES.load(Ordering::Relaxed) - live) / RETAINED as isize;
        println!(
            "{name:<7} compiled {compiled_us:7.2} us {compiled_allocations:6.0} allocations; \
             cached {cached_us:6.2} us {cached_allocations:4.0} allocations; \
             {retained} bytes retained per cached statement"
        );
    }
}
