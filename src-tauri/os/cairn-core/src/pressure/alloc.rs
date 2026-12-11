//! Process-wide allocation counters behind a `#[global_allocator]` wrapper.
//!
//! [`CountingAllocator`] wraps the [`System`] allocator and maintains three
//! monotonic totals: bytes allocated, bytes freed, and allocation calls. The
//! wrapper TYPE and its counters live here in shared code; each daemon binary
//! (`cairn-orch`, `cairn-server`) installs it as its `#[global_allocator]`.
//! The desktop app and cairn-core tests do NOT install it, so the counters
//! simply stay at zero there.
//!
//! # Sharded counters
//!
//! Every allocation in the process passes through these counters, so a single
//! set of global atomics is one cache line every allocating thread pulls
//! exclusive on every call; under a many-threaded allocation burst that line
//! dominates the profile. Instead the totals are split across [`SHARDS`]
//! cache-line-aligned slots. Each thread is assigned a slot round-robin on its
//! first allocation and only ever adds to that slot, so the relaxed
//! `fetch_add`s hit a line no other thread is writing unless more than
//! [`SHARDS`] threads have been assigned and two live ones share a slot.
//! [`AllocSnapshot::read`] sums every slot; the sum is exact (no thread's
//! counts are discarded when it exits) but not an atomic cut across slots,
//! which the 10 s profiler record tolerates.
//!
//! The per-thread slot index is a `const`-initialised `Cell<usize>`
//! thread-local. A `const` initialiser on a type without `Drop` compiles to a
//! plain native TLS slot: reading it never allocates (no re-entry into this
//! allocator), registers no destructor, and stays readable during thread
//! teardown, so allocations made by other thread-local destructors are still
//! counted. Should the key ever be unavailable, the call falls back to slot 0.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Number of counter slots. 256 slots of 128 bytes is 32 KiB of statics, and
/// keeps live threads on distinct lines well past the daemon's thread count.
const SHARDS: usize = 256;

/// Marks a thread that has not been assigned a slot yet.
const UNASSIGNED: usize = usize::MAX;

/// One thread-group's share of the totals, aligned to 128 bytes (the cache
/// line on Apple silicon, and the adjacent-line prefetch pair on x86) so no
/// two slots share a line.
#[repr(align(128))]
struct Shard {
    allocated: AtomicU64,
    deallocated: AtomicU64,
    count: AtomicU64,
}

impl Shard {
    const fn new() -> Self {
        Self {
            allocated: AtomicU64::new(0),
            deallocated: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }
}

struct ShardedCounters {
    shards: [Shard; SHARDS],
}

/// Next round-robin slot to hand a thread; touched once per thread.
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static SHARD_INDEX: Cell<usize> = const { Cell::new(UNASSIGNED) };
}

#[inline]
fn shard_index() -> usize {
    SHARD_INDEX
        .try_with(|slot| {
            let index = slot.get();
            if index != UNASSIGNED {
                return index;
            }
            let index = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS;
            slot.set(index);
            index
        })
        .unwrap_or(0)
}

impl ShardedCounters {
    const fn new() -> Self {
        Self {
            shards: [const { Shard::new() }; SHARDS],
        }
    }

    #[inline]
    fn shard(&self) -> &Shard {
        &self.shards[shard_index()]
    }

    #[inline]
    fn record_alloc(&self, bytes: usize) {
        let shard = self.shard();
        shard.allocated.fetch_add(bytes as u64, Ordering::Relaxed);
        shard.count.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn record_dealloc(&self, bytes: usize) {
        self.shard()
            .deallocated
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// A realloc counts as free-old + alloc-new so live bytes stay accurate
    /// across in-place and moved reallocations alike.
    #[inline]
    fn record_realloc(&self, old_bytes: usize, new_bytes: usize) {
        let shard = self.shard();
        shard
            .deallocated
            .fetch_add(old_bytes as u64, Ordering::Relaxed);
        shard
            .allocated
            .fetch_add(new_bytes as u64, Ordering::Relaxed);
        shard.count.fetch_add(1, Ordering::Relaxed);
    }

    /// Sum every slot, per counter. A slot's `deallocated` may exceed its
    /// `allocated` when its threads free memory other slots' threads
    /// allocated; that is harmless because only the per-counter sums are
    /// compared. Wrapping adds only define u64 overflow, which a byte total
    /// cannot reach in practice.
    fn snapshot(&self) -> AllocSnapshot {
        let mut snapshot = AllocSnapshot {
            total_allocated_bytes: 0,
            total_deallocated_bytes: 0,
            alloc_count: 0,
        };
        for shard in &self.shards {
            snapshot.total_allocated_bytes = snapshot
                .total_allocated_bytes
                .wrapping_add(shard.allocated.load(Ordering::Relaxed));
            snapshot.total_deallocated_bytes = snapshot
                .total_deallocated_bytes
                .wrapping_add(shard.deallocated.load(Ordering::Relaxed));
            snapshot.alloc_count = snapshot
                .alloc_count
                .wrapping_add(shard.count.load(Ordering::Relaxed));
        }
        snapshot
    }
}

static COUNTERS: ShardedCounters = ShardedCounters::new();

/// A `#[global_allocator]`-compatible wrapper around [`System`] that counts the
/// bytes allocated/freed and the number of allocations. Zero-sized.
pub struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            COUNTERS.record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        COUNTERS.record_dealloc(layout.size());
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc_zeroed(layout);
        if !ptr.is_null() {
            COUNTERS.record_alloc(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = System.realloc(ptr, layout, new_size);
        if !new_ptr.is_null() {
            COUNTERS.record_realloc(layout.size(), new_size);
        }
        new_ptr
    }
}

/// A point-in-time read of the allocation counters.
#[derive(Debug, Clone, Copy)]
pub struct AllocSnapshot {
    pub(crate) total_allocated_bytes: u64,
    pub(crate) total_deallocated_bytes: u64,
    pub(crate) alloc_count: u64,
}

impl AllocSnapshot {
    /// Read the current counters.
    pub(crate) fn read() -> Self {
        COUNTERS.snapshot()
    }

    /// Live (not-yet-freed) bytes = allocated - deallocated. Saturating because
    /// the slots are read one after another without a lock, so a concurrent
    /// dealloc can momentarily make deallocated exceed the allocated value we
    /// read.
    pub(crate) fn live_bytes(&self) -> u64 {
        self.total_allocated_bytes
            .saturating_sub(self.total_deallocated_bytes)
    }

    /// Bytes allocated since an earlier snapshot.
    pub(crate) fn allocated_since(&self, prev: &AllocSnapshot) -> u64 {
        self.total_allocated_bytes
            .saturating_sub(prev.total_allocated_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    // The process's real `#[global_allocator]` in the cairn-core test binary is
    // the default System allocator, so nothing else touches these static
    // counters. Driving `CountingAllocator`'s methods directly here exercises
    // the counting logic and the System delegation without a second global
    // allocator; before/after deltas stay robust to any parallel test.
    #[test]
    fn counting_allocator_tracks_alloc_and_dealloc() {
        let before = AllocSnapshot::read();
        let layout = Layout::from_size_align(4096, 8).unwrap();
        // SAFETY: layout is valid and non-zero; the pointer is freed below with
        // the same layout it was allocated with.
        unsafe {
            let ptr = CountingAllocator.alloc(layout);
            assert!(!ptr.is_null());
            let after_alloc = AllocSnapshot::read();
            assert!(
                after_alloc.total_allocated_bytes >= before.total_allocated_bytes + 4096,
                "allocated bytes should grow by at least the layout size"
            );
            assert!(after_alloc.alloc_count > before.alloc_count);
            CountingAllocator.dealloc(ptr, layout);
        }
        let after = AllocSnapshot::read();
        assert!(after.total_deallocated_bytes >= before.total_deallocated_bytes + 4096);
    }

    /// More threads than slots, each recording a known pattern and exiting:
    /// the summed totals are exact, including where threads shared a slot,
    /// freed on a different slot than they allocated on, or were gone before
    /// the read.
    #[test]
    fn totals_are_exact_after_threads_exit() {
        const THREADS: usize = SHARDS + 16;
        const OPS: u64 = 500;
        let counters: &'static ShardedCounters = Box::leak(Box::new(ShardedCounters::new()));
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                std::thread::spawn(move || {
                    let size = t + 1;
                    for _ in 0..OPS {
                        counters.record_alloc(size);
                        counters.record_dealloc(size);
                    }
                    counters.record_realloc(size, 2 * size);
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        let snapshot = counters.snapshot();
        let size_sum: u64 = (1..=THREADS as u64).sum();
        assert_eq!(snapshot.total_allocated_bytes, size_sum * (OPS + 2));
        assert_eq!(snapshot.total_deallocated_bytes, size_sum * (OPS + 1));
        assert_eq!(snapshot.alloc_count, THREADS as u64 * (OPS + 1));
        assert_eq!(snapshot.live_bytes(), size_sum);
    }

    /// Allocations made by a thread-local destructor during thread teardown,
    /// after the slot index was first touched or not, are still counted.
    #[test]
    fn allocations_during_thread_teardown_are_counted() {
        static TEARDOWN: ShardedCounters = ShardedCounters::new();
        struct RecordOnDrop;
        impl Drop for RecordOnDrop {
            fn drop(&mut self) {
                TEARDOWN.record_alloc(64);
                TEARDOWN.record_dealloc(64);
            }
        }
        thread_local! {
            static GUARD: RecordOnDrop = const { RecordOnDrop };
        }
        std::thread::spawn(|| GUARD.with(|_| {})).join().unwrap();
        let snapshot = TEARDOWN.snapshot();
        assert_eq!(snapshot.total_allocated_bytes, 64);
        assert_eq!(snapshot.total_deallocated_bytes, 64);
        assert_eq!(snapshot.alloc_count, 1);
    }

    #[test]
    fn live_and_since_are_saturating_deltas() {
        let prev = AllocSnapshot {
            total_allocated_bytes: 1_000,
            total_deallocated_bytes: 400,
            alloc_count: 10,
        };
        let now = AllocSnapshot {
            total_allocated_bytes: 3_000,
            total_deallocated_bytes: 1_000,
            alloc_count: 25,
        };
        assert_eq!(now.live_bytes(), 2_000);
        assert_eq!(now.allocated_since(&prev), 2_000);
        // Saturating: a stale prev never yields a negative/underflowed delta.
        assert_eq!(prev.allocated_since(&now), 0);
    }

    /// The single-cache-line design this module replaced, kept only as the
    /// bench's baseline.
    struct SharedLineAllocator;
    static SHARED_ALLOCATED: AtomicU64 = AtomicU64::new(0);
    static SHARED_DEALLOCATED: AtomicU64 = AtomicU64::new(0);
    static SHARED_COUNT: AtomicU64 = AtomicU64::new(0);

    unsafe impl GlobalAlloc for SharedLineAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = System.alloc(layout);
            if !ptr.is_null() {
                SHARED_ALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
                SHARED_COUNT.fetch_add(1, Ordering::Relaxed);
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            System.dealloc(ptr, layout);
            SHARED_DEALLOCATED.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
    }

    /// Mean per-thread wall time per alloc/free pair with `threads` threads
    /// started together, each allocating and freeing a small block `pairs`
    /// times through `allocator`.
    fn ns_per_pair<A: GlobalAlloc + Sync + 'static>(
        allocator: &'static A,
        threads: usize,
        pairs: u32,
    ) -> f64 {
        let barrier = Arc::new(Barrier::new(threads));
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let layout = Layout::from_size_align(48, 8).unwrap();
                    barrier.wait();
                    let start = Instant::now();
                    for i in 0..pairs {
                        // SAFETY: valid non-zero layout; freed with the same
                        // layout immediately after a write through it.
                        unsafe {
                            let ptr = allocator.alloc(layout);
                            assert!(!ptr.is_null());
                            ptr.write_volatile(i as u8);
                            allocator.dealloc(std::hint::black_box(ptr), layout);
                        }
                    }
                    start.elapsed()
                })
            })
            .collect();
        let total: Duration = handles.into_iter().map(|h| h.join().unwrap()).sum();
        total.as_nanos() as f64 / threads as f64 / f64::from(pairs)
    }

    /// Run by hand in release mode:
    /// `cargo test --release -p cairn-core --features test-utils --lib pressure::alloc::tests::bench_counter_contention -- --ignored --nocapture`
    #[test]
    #[ignore = "benchmark; run by hand with --release --nocapture"]
    fn bench_counter_contention() {
        const PAIRS: u32 = 2_000_000;
        let cores = std::thread::available_parallelism().map_or(0, |n| n.get());
        println!("available parallelism: {cores}; {PAIRS} alloc/free pairs per thread");
        println!("threads  system ns/pair  shared-line ns/pair  sharded ns/pair");
        for threads in [1, 16, 48] {
            let system = ns_per_pair(&System, threads, PAIRS);
            let shared = ns_per_pair(&SharedLineAllocator, threads, PAIRS);
            let sharded = ns_per_pair(&CountingAllocator, threads, PAIRS);
            println!("{threads:>7}  {system:>14.1}  {shared:>19.1}  {sharded:>15.1}");
        }
    }
}
