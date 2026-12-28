use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_db::storage::{DrainBudget, LocalDb, MigrationRunner, TURSO_MIGRATIONS};

struct CountingAllocator;

static LIVE_BYTES: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        LIVE_BYTES.fetch_add(layout.size() as isize, Ordering::Relaxed);
        System.alloc_zeroed(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE_BYTES.fetch_add(
            new_size as isize - layout.size() as isize,
            Ordering::Relaxed,
        );
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

const ROWS: u64 = 300_000;
const WIDE_ROWS: u64 = 10_000;
const GROUPS: u64 = 1_500;
const HOT_KEYS: u64 = 20_000;
const READERS: [usize; 3] = [1, 8, 24];
const ARM: Duration = Duration::from_secs(12);
const WRITE_EVERY: Duration = Duration::from_millis(10);
const FOLD_EVERY: Duration = Duration::from_secs(3);
const SORTS: usize = 15;

struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

fn live_mib() -> f64 {
    LIVE_BYTES.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0)
}

fn read_syscalls() -> Option<u64> {
    std::fs::read_to_string("/proc/self/io")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("syscr: ")?.parse().ok())
}

fn percentile(sorted: &[f64], share: f64) -> f64 {
    sorted[((sorted.len() - 1) as f64 * share) as usize]
}

async fn rows(db: &LocalDb, sql: String) -> usize {
    db.read(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, ()).await?;
            let mut count = 0;
            while rows.next().await?.is_some() {
                count += 1;
            }
            Ok(count)
        })
    })
    .await
    .unwrap()
}

async fn fold(db: &LocalDb) -> Option<usize> {
    let report = db
        .checkpoint(3, Duration::from_millis(50), DrainBudget::PRODUCTION)
        .await
        .unwrap();
    report.succeeded().then_some(report.idle_retired)
}

async fn load(db: &LocalDb) {
    db.execute_script(
        "CREATE TABLE bench_rows(id INTEGER PRIMARY KEY, k TEXT, grp INTEGER, sort_key INTEGER, body TEXT);
         CREATE INDEX bench_rows_k ON bench_rows(k);
         CREATE INDEX bench_rows_grp ON bench_rows(grp);
         CREATE TABLE bench_wide(id INTEGER PRIMARY KEY, data TEXT);",
    )
    .await
    .unwrap();
    let body = "x".repeat(400);
    let wide = "y".repeat(20_000);
    for start in (0..ROWS).step_by(500) {
        let values: Vec<String> = (start..start + 500)
            .map(|n| {
                let scattered = (n * 7919) % ROWS;
                format!(
                    "({},'k{n:08}',{},{scattered},'{body}')",
                    n + 1,
                    scattered % GROUPS
                )
            })
            .collect();
        db.execute(
            format!("INSERT INTO bench_rows VALUES {}", values.join(",")),
            (),
        )
        .await
        .unwrap();
        if start % 50_000 == 0 {
            fold(db).await;
        }
    }
    for start in (0..WIDE_ROWS).step_by(50) {
        let values: Vec<String> = (start..start + 50)
            .map(|n| format!("({},'{wide}')", n + 1))
            .collect();
        db.execute(
            format!("INSERT INTO bench_wide VALUES {}", values.join(",")),
            (),
        )
        .await
        .unwrap();
        if start % 2_000 == 0 {
            fold(db).await;
        }
    }
    fold(db).await.expect("the loaded database must fold");
}

fn next_query(random: &mut Random) -> (&'static str, String) {
    match random.below(20) {
        0..=12 => (
            "point",
            format!(
                "SELECT body FROM bench_rows WHERE k = 'k{:08}'",
                (random.below(HOT_KEYS) * 7919) % ROWS
            ),
        ),
        13..=16 => (
            "list200",
            format!(
                "SELECT id, body FROM bench_rows WHERE grp = {} LIMIT 200",
                random.below(GROUPS)
            ),
        ),
        _ => (
            "overflow",
            format!(
                "SELECT data FROM bench_wide WHERE id = {}",
                random.below(WIDE_ROWS) + 1
            ),
        ),
    }
}

async fn arm(db: &Arc<LocalDb>, readers: usize) {
    fold(db).await;
    let base = live_mib();
    let stop = Arc::new(AtomicBool::new(false));
    let syscalls = read_syscalls();
    let reading: Vec<_> = (0..readers)
        .map(|reader| {
            let (db, stop) = (db.clone(), stop.clone());
            tokio::spawn(async move {
                let mut random = Random(88_172_645_463_325_252 + reader as u64);
                let mut taken: BTreeMap<&'static str, Vec<f64>> = BTreeMap::new();
                while !stop.load(Ordering::Relaxed) {
                    let (kind, sql) = next_query(&mut random);
                    let started = Instant::now();
                    rows(&db, sql).await;
                    taken
                        .entry(kind)
                        .or_default()
                        .push(started.elapsed().as_secs_f64() * 1e6);
                    // WHY: cached reads never suspend, so more readers than workers starve the timer.
                    tokio::task::yield_now().await;
                }
                taken
            })
        })
        .collect();
    let writing = {
        let (db, stop) = (db.clone(), stop.clone());
        tokio::spawn(async move {
            let mut random = Random(1_234_567);
            let mut taken = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let id = random.below(ROWS) + 1;
                let started = Instant::now();
                db.execute(
                    format!("UPDATE bench_rows SET sort_key = sort_key + 1 WHERE id = {id}"),
                    (),
                )
                .await
                .unwrap();
                taken.push(started.elapsed().as_secs_f64() * 1e6);
                tokio::time::sleep(WRITE_EVERY).await;
            }
            taken
        })
    };
    let started = Instant::now();
    let mut retired = Vec::new();
    let mut held: f64 = 0.0;
    while started.elapsed() < ARM {
        tokio::time::sleep(FOLD_EVERY).await;
        held = held.max(live_mib() - base);
        retired.push(fold(db).await);
    }
    stop.store(true, Ordering::Relaxed);
    let mut taken: BTreeMap<&'static str, Vec<f64>> = BTreeMap::new();
    for reader in reading {
        for (kind, times) in reader.await.unwrap() {
            taken.entry(kind).or_default().extend(times);
        }
    }
    let queries: usize = taken.values().map(Vec::len).sum();
    let reads = read_syscalls()
        .zip(syscalls)
        .map(|(after, before)| (after - before) as f64 / queries as f64);
    taken.insert("write", writing.await.unwrap());
    println!(
        "readers={readers} queries={queries} read_syscalls_per_query={} peak_live_mib={held:.0} idle_retired={retired:?}",
        reads.map_or("n/a".to_owned(), |reads| format!("{reads:.2}")),
    );
    for (kind, mut times) in taken {
        times.sort_by(f64::total_cmp);
        println!(
            "  {kind:<9} n={:<7} p50_us={:.1} p99_us={:.1}",
            times.len(),
            percentile(&times, 0.5),
            percentile(&times, 0.99),
        );
    }
}

async fn sorts(db: &LocalDb) {
    let mut times = Vec::new();
    for _ in 0..SORTS {
        let started = Instant::now();
        rows(
            db,
            "SELECT body FROM bench_rows WHERE id <= 80000 ORDER BY sort_key".to_owned(),
        )
        .await;
        times.push(started.elapsed().as_secs_f64() * 1e3);
    }
    times.sort_by(f64::total_cmp);
    println!(
        "sort 80k rows (about 33 MiB): p50_ms={:.0} max_ms={:.0}",
        percentile(&times, 0.5),
        percentile(&times, 1.0),
    );
}

#[tokio::main]
async fn main() {
    let Some(path) = std::env::args().nth(1).map(PathBuf::from) else {
        eprintln!("usage: page_cache_bench NEW_DATABASE.db");
        std::process::exit(2);
    };
    assert!(!path.exists(), "the benchmark database must not exist yet");
    let db = Arc::new(LocalDb::open(&path).await.unwrap());
    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();
    load(&db).await;
    for readers in READERS {
        arm(&db, readers).await;
    }
    sorts(&db).await;
}
