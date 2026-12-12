//! Memory-budget selection for already-scored, unprotected warm processes.
//! The host resolves job relevance and protection before supplying candidates.
use super::memory::SystemMemory;
pub const MIB: u64 = 1024 * 1024;
pub const GIB: u64 = 1024 * MIB;

/// Floor on the memory the GC keeps free: the larger of this and 10% of total.
pub const MIN_RESERVE: u64 = 2 * GIB;
/// Assumed RSS for a warm process we cannot measure and have no measured
/// siblings to borrow a median from.
pub const DEFAULT_UNMEASURED_RSS: u64 = 512 * MIB;
/// Assumed RSS of a process about to spawn when no warm sibling was measurable.
pub const DEFAULT_SPAWN_RSS: u64 = GIB;

/// The memory this host keeps free: the larger of [`MIN_RESERVE`] and 10% of
/// total. One number shared by the warm GC and session admission, so admitting
/// a session never plans to spend memory the next GC sweep would reclaim by
/// evicting a warm process.
pub fn memory_reserve(total: u64) -> u64 {
    std::cmp::max(MIN_RESERVE, total / 10)
}

/// Room a collection frees beyond the reserve for work about to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnRoom {
    /// The periodic sweep: only the reserve.
    None,
    /// A spawn of unknown size: the largest measured warm RSS, else
    /// [`DEFAULT_SPAWN_RSS`].
    NextProcess,
    /// A queued admission whose claim declares its own cost.
    Bytes(u64),
}

/// A warm process scored for possible eviction, with its measured RSS (if any).
pub struct ScoredCandidate {
    pub run_id: String,
    pub score: i32,
    pub rss: Option<u64>,
}
/// Median of a slice (upper-middle for even lengths), or `None` when empty.
pub fn median(values: &[u64]) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    Some(sorted[sorted.len() / 2])
}
/// When a collection pass has freed enough.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvictionTarget {
    /// Measured memory: stop once `available` plus what the retired runs
    /// held reaches `needed` (the reserve plus any spawn room).
    Bytes { available: u64, needed: u64 },
    /// Unmeasurable memory: stop once this many runs are retired, trimming
    /// the pool to the fallback count cap.
    Count(usize),
}

/// One collection pass's choice: the unprotected candidates in the order
/// they are given up, least relevant first, and the target that ends the
/// pass. A candidate is credited toward the target only once it is actually
/// retired, so a refused one yields to the next instead of counting as room.
pub struct EvictionPlan {
    /// Run id and the RSS credited when it is retired, lowest score first.
    candidates: Vec<(String, u64)>,
    target: EvictionTarget,
    warm_count: usize,
    available: Option<u64>,
}

impl EvictionPlan {
    pub fn new(
        mut candidates: Vec<ScoredCandidate>,
        warm_count: usize,
        system: Option<SystemMemory>,
        spawn_room: SpawnRoom,
        max_warm: usize,
    ) -> Self {
        // Impute unmeasured RSS from the median of measured siblings so an
        // un-probeable process still counts toward the budget.
        let measured: Vec<u64> = candidates.iter().filter_map(|c| c.rss).collect();
        let imputed_rss = median(&measured).unwrap_or(DEFAULT_UNMEASURED_RSS);
        candidates.sort_by_key(|candidate| candidate.score);
        let target = match system {
            Some(SystemMemory { total, available }) => {
                let spawn_room = match spawn_room {
                    SpawnRoom::None => 0,
                    SpawnRoom::NextProcess => {
                        measured.iter().copied().max().unwrap_or(DEFAULT_SPAWN_RSS)
                    }
                    SpawnRoom::Bytes(bytes) => bytes,
                };
                EvictionTarget::Bytes {
                    available,
                    needed: memory_reserve(total).saturating_add(spawn_room),
                }
            }
            // The total warm count (protected included) is the pool's real
            // size, but only unprotected candidates are given up.
            None => EvictionTarget::Count(warm_count.saturating_sub(max_warm)),
        };
        Self {
            candidates: candidates
                .into_iter()
                .map(|candidate| {
                    let rss = candidate.rss.unwrap_or(imputed_rss);
                    (candidate.run_id, rss)
                })
                .collect(),
            target,
            warm_count,
            available: system.map(|system| system.available),
        }
    }

    fn met(&self, reclaimed: u64, retired: usize) -> bool {
        match self.target {
            EvictionTarget::Bytes { available, needed } => {
                available.saturating_add(reclaimed) >= needed
            }
            EvictionTarget::Count(count) => retired >= count,
        }
    }

    /// Offer each candidate to `retire` in order, once, until the target is
    /// met, crediting only those it retired (`true`). Returns the retired run
    /// ids.
    pub fn walk(self, mut retire: impl FnMut(&str) -> bool) -> Vec<String> {
        let mut retired = Vec::new();
        let mut refused = 0usize;
        let mut reclaimed = 0u64;
        for (run_id, rss) in &self.candidates {
            if self.met(reclaimed, retired.len()) {
                break;
            }
            if retire(run_id) {
                reclaimed = reclaimed.saturating_add(*rss);
                retired.push(run_id.clone());
            } else {
                refused += 1;
            }
        }
        log::info!(
            "GC: warm={} candidates={} agg_rss={}MiB available={}MiB measurable={} retired {} run(s), refused {}: {:?}",
            self.warm_count,
            self.candidates.len(),
            self.candidates.iter().map(|(_, rss)| rss).sum::<u64>() / MIB,
            self.available.unwrap_or(0) / MIB,
            self.available.is_some(),
            retired.len(),
            refused,
            retired
                .iter()
                .map(|r| r[..r.len().min(8)].to_string())
                .collect::<Vec<_>>(),
        );
        retired
    }
}

/// The runs a pass would give up if every one were retired.
pub fn choose_evictions(
    candidates: Vec<ScoredCandidate>,
    warm_count: usize,
    system: Option<SystemMemory>,
    spawn_room: SpawnRoom,
    max_warm: usize,
) -> Vec<String> {
    EvictionPlan::new(candidates, warm_count, system, spawn_room, max_warm).walk(|_| true)
}

/// An unprotected idle process scored for retirement to the pipe budget, with
/// what its process tree holds of the kernel's pipe buffers.
pub struct PipeScoredCandidate {
    pub run_id: String,
    pub score: i32,
    pub pipe_bytes: u64,
}

/// The idle processes to retire so the idle pool's pipe buffers fit `budget`:
/// least relevant first, crediting each one's bytes until
/// `idle_total_bytes` less the credit is within budget. `idle_total_bytes`
/// counts protected processes too, which are never candidates, so a pool
/// whose protected share alone exceeds the budget retires every candidate and
/// stays over. A candidate holding nothing frees nothing and is never chosen.
pub fn choose_pipe_budget_evictions(
    mut candidates: Vec<PipeScoredCandidate>,
    idle_total_bytes: u64,
    budget: u64,
) -> Vec<String> {
    candidates.sort_by_key(|candidate| candidate.score);
    let mut remaining = idle_total_bytes;
    let mut chosen = Vec::new();
    for candidate in candidates {
        if remaining <= budget {
            break;
        }
        if candidate.pipe_bytes == 0 {
            continue;
        }
        remaining = remaining.saturating_sub(candidate.pipe_bytes);
        chosen.push(candidate.run_id);
    }
    chosen
}

/// The order a full explicit unit ceiling gives up unprotected warm
/// processes, least relevant first, so a queued session can take one's
/// place. Each eviction frees exactly one unit and its release re-triggers
/// promotion, so the caller stops at the first retired. Callers pass only
/// unprotected candidates.
pub fn unit_eviction_order(mut candidates: Vec<ScoredCandidate>) -> Vec<String> {
    candidates.sort_by_key(|candidate| candidate.score);
    candidates
        .into_iter()
        .map(|candidate| candidate.run_id)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(run_id: &str, score: i32, rss: Option<u64>) -> ScoredCandidate {
        ScoredCandidate {
            run_id: run_id.into(),
            score,
            rss,
        }
    }

    #[test]
    fn byte_spawn_room_reclaims_exactly_what_the_head_needs() {
        // 64 GiB total keeps a 6.4 GiB reserve; 6.5 GiB is available. A 1 GiB
        // head needs 0.9 GiB more: the lowest-scoring 600 MiB process is not
        // enough alone, so two go, and the third stays.
        let evicted = choose_evictions(
            vec![
                candidate("keep", 50, Some(600 * MIB)),
                candidate("first", -30, Some(600 * MIB)),
                candidate("second", -10, Some(600 * MIB)),
            ],
            3,
            Some(SystemMemory {
                total: 64 * GIB,
                available: memory_reserve(64 * GIB) + 100 * MIB,
            }),
            SpawnRoom::Bytes(GIB),
            6,
        );
        assert_eq!(evicted, vec!["first".to_string(), "second".to_string()]);
        assert!(choose_evictions(
            vec![candidate("idle", -30, Some(600 * MIB))],
            1,
            Some(SystemMemory {
                total: 64 * GIB,
                available: memory_reserve(64 * GIB) + 100 * MIB,
            }),
            SpawnRoom::None,
            6,
        )
        .is_empty());
    }

    #[test]
    fn unit_eviction_order_is_least_relevant_first() {
        assert_eq!(
            unit_eviction_order(vec![
                candidate("viewed", 50, None),
                candidate("stale", -90, None),
                candidate("recent", -10, None),
            ]),
            ["stale", "recent", "viewed"]
        );
        assert!(unit_eviction_order(Vec::new()).is_empty());
    }

    fn piped(run_id: &str, score: i32, pipe_bytes: u64) -> PipeScoredCandidate {
        PipeScoredCandidate {
            run_id: run_id.into(),
            score,
            pipe_bytes,
        }
    }

    #[test]
    fn the_pipe_budget_retires_least_relevant_first_until_the_pool_fits() {
        // Under budget: nothing.
        assert!(choose_pipe_budget_evictions(vec![piped("a", -50, 100)], 300, 400).is_empty());
        // 900 over a 500 budget, 300 of it protected (not a candidate): the
        // lowest score goes first, a holder of nothing is passed over, and the
        // pass stops once the rest fits.
        assert_eq!(
            choose_pipe_budget_evictions(
                vec![
                    piped("recent", -10, 200),
                    piped("empty", -90, 0),
                    piped("stale", -60, 200),
                    piped("older", -30, 200),
                ],
                900,
                500,
            ),
            vec!["stale".to_string(), "older".to_string()]
        );
        // A larger holder credits more: one 600-byte retire does what two
        // 200-byte ones would.
        assert_eq!(
            choose_pipe_budget_evictions(
                vec![piped("codex", -60, 600), piped("claude", -50, 200)],
                900,
                400,
            ),
            vec!["codex".to_string()]
        );
        // Protected processes alone over budget: every candidate goes and
        // the pool stays over, which the caller reports.
        assert_eq!(
            choose_pipe_budget_evictions(vec![piped("only", 0, 100)], 1_000, 400),
            vec!["only".to_string()]
        );
    }

    /// 64 GiB keeps a 6.4 GiB reserve; 100 MiB short, so one 600 MiB
    /// process meets it.
    fn one_short() -> EvictionPlan {
        EvictionPlan::new(
            vec![
                candidate("third", 50, Some(600 * MIB)),
                candidate("first", -30, Some(600 * MIB)),
                candidate("second", -10, Some(600 * MIB)),
            ],
            3,
            Some(SystemMemory {
                total: 64 * GIB,
                available: memory_reserve(64 * GIB) - 100 * MIB,
            }),
            SpawnRoom::None,
            6,
        )
    }

    #[test]
    fn the_walk_credits_only_retired_candidates_and_stops_at_the_target() {
        let mut offered = Vec::new();
        let retired = one_short().walk(|run_id| {
            offered.push(run_id.to_string());
            run_id != "first"
        });
        assert_eq!(retired, ["second"]);
        assert_eq!(offered, ["first", "second"], "each offered once, in order");

        let mut offered = 0;
        let retired = one_short().walk(|_| {
            offered += 1;
            false
        });
        assert!(retired.is_empty());
        assert_eq!(offered, 3, "every candidate is offered once");

        // The count fallback counts only retired runs too.
        let plan = EvictionPlan::new(
            vec![
                candidate("first", -30, None),
                candidate("second", -10, None),
                candidate("third", 0, None),
            ],
            3,
            None,
            SpawnRoom::None,
            2,
        );
        assert_eq!(plan.walk(|run_id| run_id != "first"), ["second"]);
    }
}
