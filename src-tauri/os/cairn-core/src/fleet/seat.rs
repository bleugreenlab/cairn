//! Precedence among waiting work, as far as the runner orders it.
//!
//! The executor judges one offer at a time and orders nothing that waits: the
//! runner's dispatcher ([`super::dispatcher::Waiting`]) and the queue's lines
//! for a machine's provisioning hold ([`super::queue::QueueEntry`]) are the only
//! orderings, and both rank by the same pair: an entry's [`Seat::tier`], then
//! the executor's own [`cairn_common::executor_protocol::queue_rank`]. Priority
//! aging still applies inside a tier, so a seat is never flattened by it.
//!
//! A seat is runner-local and never crosses the wire, which is why it exists
//! instead of another `CellPriority`: an older executor drops a frame carrying
//! a variant it does not know, and aging would flatten the class within
//! seconds anyway (tenet 1502, which supersedes 1444). A `cairn:~/checks`
//! request filling a missing branch verdict on a handed-off head sits with
//! branch review (tenet 1530).

use super::purpose::PurposeKey;

/// How long a main-cadence lane past its freshness ceiling outranks, and how
/// an exploratory one-off run yields, relative to every other kind of waiting
/// work (tenet 1530).
///
/// The order, earliest first: a merge-queue recovery batch; a merge-queue
/// batch (tenet 1547); a main-cadence lane past its ceiling; branch review,
/// handoff, write, interactive and every other kind of work; a main-cadence
/// lane before its ceiling; an exploratory one-off check run. A lower tier
/// still takes any room that fits when nothing above it is offered that room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Seat {
    /// A merge-queue batch lane: the candidate the queue is deciding whether
    /// to land on `main`. It stands ahead of every other kind of waiting work
    /// and is entitled to hold room from the moment it waits; a recovery
    /// batch (the queue restoring a red `main`) stands ahead of a regular one.
    MergeQueue { recovery: bool },
    /// An exploratory one-off run (tenet 1530): behind every other kind
    /// of waiting work, never aged past it,
    /// and never holding room another tier's work waits for.
    Deferred,
    /// Branch review, handoff, write, interactive and every other kind of
    /// work.
    Ordinary,
    /// The live answer of a main-cadence lane. It yields until
    /// `standing_from_unix_ms`, its freshness ceiling, then stands ahead of
    /// every other kind of waiting work and is entitled to hold room.
    ///
    /// `answers_ordinary` is set when ordinary work (a branch review that
    /// coalesced onto it, say) waits on the same execution: it then never
    /// yields below that work, and still stands at its ceiling.
    Cadence {
        standing_from_unix_ms: u64,
        answers_ordinary: bool,
    },
}

impl Seat {
    /// A main-cadence lane's own seat, before any other work shares it.
    pub(crate) const fn cadence(standing_from_unix_ms: u64) -> Seat {
        Seat::Cadence {
            standing_from_unix_ms,
            answers_ordinary: false,
        }
    }

    /// Larger is earlier.
    pub(crate) fn tier(self, now_unix_ms: u64) -> u8 {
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

    /// The instant this seat itself entitles its work to hold room, when it
    /// does: a main-cadence lane from its freshness ceiling, a merge-queue
    /// lane at once. Other seats hold room only on the plan's wait horizon.
    pub(crate) fn entitled_from(self) -> Option<u64> {
        match self {
            Seat::Cadence {
                standing_from_unix_ms,
                ..
            } => Some(standing_from_unix_ms),
            Seat::MergeQueue { .. } => Some(0),
            Seat::Ordinary | Seat::Deferred => None,
        }
    }

    /// The one seat an execution waits in, from the seats of every request
    /// it answers (each request's own [`CheckSeat::seat`]): it ranks as the
    /// highest of them at every instant. A main-cadence request contributes
    /// its ceiling (the earliest, when several do), so the promotion
    /// deadline survives sharing; ordinary work lifts it out of yielding;
    /// and it is deferred only when every request it answers is. A
    /// merge-queue request outranks every other seat, a recovery one most of
    /// all; it is listed for completeness, since a merge-queue request keeps
    /// an execution of its own. `None` for no requests.
    pub(crate) fn of_all(seats: impl IntoIterator<Item = Seat>) -> Option<Seat> {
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

    /// Whether this work waits behind ordinary work at `now`: a deliberate
    /// one-off run, or a main-cadence lane before its ceiling.
    pub(crate) fn yields(self, now_unix_ms: u64) -> bool {
        self.tier(now_unix_ms) < Seat::Ordinary.tier(now_unix_ms)
    }

    /// Whether this work stands ahead of ordinary work at `now`: a
    /// merge-queue lane, or a main-cadence lane past its ceiling.
    pub(crate) fn stands(self, now_unix_ms: u64) -> bool {
        matches!(self, Seat::Cadence { .. } | Seat::MergeQueue { .. })
            && self.tier(now_unix_ms) > Seat::Ordinary.tier(0)
    }

    /// The seat as a placement record and the queue journal name it.
    pub(crate) fn describe(self, now_unix_ms: u64) -> String {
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

/// How a check submission asks to wait for room, before placement turns it
/// into a [`Seat`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CheckSeat {
    /// Branch review, handoff, carried, write and planning lanes.
    #[default]
    Ordinary,
    /// An exploratory request, not a missing-verdict repair on a handed-off
    /// head (tenet 1530). An execution
    /// is deferred only while every request it answers is one of these
    /// ([`Seat::of_all`]).
    Deferred,
    /// A main-cadence lane: the standing question it answers, and the
    /// instant its freshness ceiling passes (`checks_main::standing_from`).
    Cadence {
        purpose: PurposeKey,
        standing_from_unix_ms: u64,
    },
    /// A merge-queue batch lane (tenet 1547); `recovery` when the batch
    /// restores a red `main`, and the cell it runs in and the company it
    /// keeps.
    MergeQueue {
        recovery: bool,
        cell: MergeQueueCell,
    },
}

/// The cell a merge-queue lane runs in and the company it keeps (tenet 1547).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeQueueCell {
    /// `merge-queue:{project}:{lane}`. The executor returns the lane to the
    /// cell it last built in and pins that cell against idle eviction, so
    /// consecutive batches build incrementally.
    pub affinity_key: String,
    /// Set for a batch-isolated lane: the batch's lanes run beside each other
    /// and no compile outside the batch runs beside them.
    pub companion_group: Option<u64>,
    /// The executor that last ran this lane, which holds its pinned warm
    /// cell: placement prefers it among the machines that fit, and never
    /// waits for it.
    pub warm_executor: Option<String>,
}

impl CheckSeat {
    /// The merge-queue lane's cell, when this is one.
    pub fn merge_queue_cell(&self) -> Option<&MergeQueueCell> {
        match self {
            CheckSeat::MergeQueue { cell, .. } => Some(cell),
            CheckSeat::Ordinary | CheckSeat::Deferred | CheckSeat::Cadence { .. } => None,
        }
    }
}

impl CheckSeat {
    /// The standing question this submission answers, when it answers one.
    pub fn purpose(&self) -> Option<&PurposeKey> {
        match self {
            CheckSeat::Cadence { purpose, .. } => Some(purpose),
            CheckSeat::Ordinary | CheckSeat::Deferred | CheckSeat::MergeQueue { .. } => None,
        }
    }

    /// This request's own seat, which [`Seat::of_all`] combines with those
    /// of every other request its execution answers.
    pub(crate) fn seat(&self) -> Seat {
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

    /// Sharing an execution never ranks it below any request it answers:
    /// review lifts a fresh cadence lane out of yielding without losing its
    /// ceiling, and only all-deferred work stays deferred.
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

    /// A merge-queue batch stands ahead of a main-cadence lane past its
    /// ceiling at every instant, recovery ahead of regular, and is entitled
    /// to hold room as soon as it waits.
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
