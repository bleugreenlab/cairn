use super::purpose::PurposeKey;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seat {
    MergeQueue {
        recovery: bool,
    },
    Deferred,
    Ordinary,
    Cadence {
        standing_from_unix_ms: u64,
        answers_ordinary: bool,
    },
}

impl Seat {
    pub const fn cadence(standing_from_unix_ms: u64) -> Seat {
        Seat::Cadence {
            standing_from_unix_ms,
            answers_ordinary: false,
        }
    }

    pub fn tier(self, now_unix_ms: u64) -> u8 {
        match self {
            Seat::Deferred => 0,
            Seat::Cadence {
                standing_from_unix_ms,
                answers_ordinary,
            } if now_unix_ms < standing_from_unix_ms => {
                if answers_ordinary {
                    2
                } else {
                    1
                }
            }
            Seat::Ordinary => 2,
            Seat::Cadence { .. } => 3,
            Seat::MergeQueue { recovery: false } => 4,
            Seat::MergeQueue { recovery: true } => 5,
        }
    }

    pub fn entitled_from(self) -> Option<u64> {
        match self {
            Seat::Cadence {
                standing_from_unix_ms,
                ..
            } => Some(standing_from_unix_ms),
            Seat::MergeQueue { .. } => Some(0),
            Seat::Ordinary | Seat::Deferred => None,
        }
    }

    pub fn of_all(seats: impl IntoIterator<Item = Seat>) -> Option<Seat> {
        let mut standing_from: Option<u64> = None;
        let mut base: Option<Seat> = None;
        let mut merge_queue: Option<bool> = None;
        for seat in seats {
            match seat {
                Seat::MergeQueue { recovery } => {
                    merge_queue = Some(merge_queue.unwrap_or(false) || recovery);
                }
                Seat::Cadence {
                    standing_from_unix_ms,
                    answers_ordinary,
                } => {
                    standing_from = Some(
                        standing_from
                            .map_or(standing_from_unix_ms, |at| at.min(standing_from_unix_ms)),
                    );
                    if answers_ordinary {
                        base = Some(Seat::Ordinary);
                    }
                }
                Seat::Ordinary => base = Some(Seat::Ordinary),
                Seat::Deferred => {
                    base.get_or_insert(Seat::Deferred);
                }
            }
        }
        if let Some(recovery) = merge_queue {
            return Some(Seat::MergeQueue { recovery });
        }
        match standing_from {
            Some(standing_from_unix_ms) => Some(Seat::Cadence {
                standing_from_unix_ms,
                answers_ordinary: base == Some(Seat::Ordinary),
            }),
            None => base,
        }
    }

    pub fn yields(self, now_unix_ms: u64) -> bool {
        self.tier(now_unix_ms) < Seat::Ordinary.tier(now_unix_ms)
    }

    pub fn stands(self, now_unix_ms: u64) -> bool {
        matches!(self, Seat::Cadence { .. } | Seat::MergeQueue { .. })
            && self.tier(now_unix_ms) > Seat::Ordinary.tier(0)
    }

    pub fn describe(self, now_unix_ms: u64) -> String {
        match self {
            Seat::Deferred => {
                "deferred: a one-off run, behind every other kind of waiting work".to_string()
            }
            Seat::Ordinary => "ordinary".to_string(),
            Seat::MergeQueue { recovery: false } => {
                "merge queue batch, ahead of all other waiting work".to_string()
            }
            Seat::MergeQueue { recovery: true } => {
                "merge queue recovery batch, ahead of all other waiting work".to_string()
            }
            Seat::Cadence {
                standing_from_unix_ms,
                answers_ordinary: true,
            } if now_unix_ms < standing_from_unix_ms => format!(
                "main cadence shared with review work, ordinary until {}",
                super::purpose::stamp(standing_from_unix_ms)
            ),
            Seat::Cadence {
                standing_from_unix_ms,
                ..
            } if now_unix_ms < standing_from_unix_ms => format!(
                "main cadence, yielding to other waiting work until {}",
                super::purpose::stamp(standing_from_unix_ms)
            ),
            Seat::Cadence {
                standing_from_unix_ms,
                ..
            } => format!(
                "main cadence, ahead of other waiting work since {}",
                super::purpose::stamp(standing_from_unix_ms)
            ),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CheckSeat {
    #[default]
    Ordinary,
    Deferred,
    Cadence {
        purpose: PurposeKey,
        standing_from_unix_ms: u64,
    },
    MergeQueue {
        recovery: bool,
        cell: MergeQueueCell,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeQueueCell {
    pub affinity_key: String,
    pub companion_group: Option<u64>,
    pub warm_executor: Option<String>,
}

impl CheckSeat {
    pub fn merge_queue_cell(&self) -> Option<&MergeQueueCell> {
        match self {
            CheckSeat::MergeQueue { cell, .. } => Some(cell),
            CheckSeat::Ordinary | CheckSeat::Deferred | CheckSeat::Cadence { .. } => None,
        }
    }
}

impl CheckSeat {
    pub fn purpose(&self) -> Option<&PurposeKey> {
        match self {
            CheckSeat::Cadence { purpose, .. } => Some(purpose),
            CheckSeat::Ordinary | CheckSeat::Deferred | CheckSeat::MergeQueue { .. } => None,
        }
    }

    pub fn seat(&self) -> Seat {
        match self {
            CheckSeat::Ordinary => Seat::Ordinary,
            CheckSeat::Deferred => Seat::Deferred,
            CheckSeat::Cadence {
                standing_from_unix_ms,
                ..
            } => Seat::cadence(*standing_from_unix_ms),
            CheckSeat::MergeQueue { recovery, .. } => Seat::MergeQueue {
                recovery: *recovery,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_four_tiers_order_as_the_tenet_states() {
        let now = 1_000;
        let mut seats = [
            Seat::Ordinary,
            Seat::cadence(now),
            Seat::Deferred,
            Seat::cadence(now + 1),
        ];
        seats.sort_by_key(|seat| std::cmp::Reverse(seat.tier(now)));
        assert_eq!(
            seats,
            [
                Seat::cadence(now),
                Seat::Ordinary,
                Seat::cadence(now + 1),
                Seat::Deferred,
            ]
        );
        assert!(Seat::Deferred.yields(now));
        assert!(Seat::cadence(now + 1).yields(now));
        assert!(!Seat::Ordinary.yields(now) && !Seat::Ordinary.stands(now));
        assert!(Seat::cadence(now).stands(now));
    }

    #[test]
    fn an_execution_ranks_as_the_highest_request_it_answers() {
        let ceiling = 5_000;
        let shared = Seat::of_all([Seat::cadence(ceiling), Seat::Ordinary]).unwrap();
        assert_eq!(
            shared,
            Seat::Cadence {
                standing_from_unix_ms: ceiling,
                answers_ordinary: true
            }
        );
        assert_eq!(shared.tier(0), Seat::Ordinary.tier(0), "never yields");
        assert!(!shared.yields(0));
        assert!(shared.stands(ceiling), "still stands at the ceiling");
        assert_eq!(
            Seat::of_all([Seat::Ordinary, Seat::cadence(ceiling)]),
            Some(shared),
            "whichever arrives first"
        );
        assert_eq!(
            Seat::of_all([Seat::cadence(ceiling), Seat::Deferred]),
            Some(Seat::cadence(ceiling))
        );
        assert_eq!(
            Seat::of_all([Seat::cadence(9_000), Seat::cadence(ceiling)]),
            Some(Seat::cadence(ceiling)),
            "the earliest ceiling"
        );
        assert_eq!(
            Seat::of_all([Seat::Deferred, Seat::Ordinary]),
            Some(Seat::Ordinary)
        );
        assert_eq!(
            Seat::of_all([Seat::Deferred, Seat::Deferred]),
            Some(Seat::Deferred)
        );
        assert_eq!(Seat::of_all([]), None);
    }

    #[test]
    fn merge_queue_seats_stand_above_every_other_tier() {
        let now = 1_000;
        let regular = Seat::MergeQueue { recovery: false };
        let recovery = Seat::MergeQueue { recovery: true };
        assert!(recovery.tier(now) > regular.tier(now));
        assert!(regular.tier(now) > Seat::cadence(0).tier(now));
        assert!(regular.tier(0) > Seat::Ordinary.tier(0));
        assert!(regular.stands(0) && recovery.stands(0));
        assert!(!regular.yields(0));
        assert_eq!(regular.entitled_from(), Some(0));
        assert_eq!(Seat::cadence(now).entitled_from(), Some(now));
        assert_eq!(Seat::Ordinary.entitled_from(), None);
        assert_eq!(
            Seat::of_all([Seat::cadence(now), regular, Seat::Ordinary]),
            Some(regular)
        );
        assert_eq!(Seat::of_all([regular, recovery]), Some(recovery));
        assert_eq!(Seat::of_all([recovery, regular]), Some(recovery));
        assert!(regular.describe(now).contains("merge queue batch"));
        assert!(recovery.describe(now).contains("recovery"));
    }
}
