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
/// The order, earliest first: a main-cadence lane past its ceiling; branch
/// review, handoff, write, interactive and every other kind of work; a
/// main-cadence lane before its ceiling; an exploratory one-off check run. A
/// lower tier still takes any room that fits when nothing above it is offered
/// that room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Seat {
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
        }
    }

    /// The one seat an execution waits in, from the seats of every request
    /// it answers (each request's own [`CheckSeat::seat`]): it ranks as the
    /// highest of them at every instant. A main-cadence request contributes
    /// its ceiling (the earliest, when several do), so the promotion
    /// deadline survives sharing; ordinary work lifts it out of yielding;
    /// and it is deferred only when every request it answers is. `None` for
    /// no requests.
    pub(crate) fn of_all(seats: impl IntoIterator<Item = Seat>) -> Option<Seat> {
        let mut standing_from: Option<u64> = None;
        let mut base: Option<Seat> = None;
        for seat in seats {
            match seat {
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

    /// Whether this is a main-cadence lane past its ceiling at `now`.
    pub(crate) fn stands(self, now_unix_ms: u64) -> bool {
        matches!(self, Seat::Cadence { .. }) && self.tier(now_unix_ms) > Seat::Ordinary.tier(0)
    }

    /// The seat as a placement record and the queue journal name it.
    pub(crate) fn describe(self, now_unix_ms: u64) -> String {
        match self {
            Seat::Deferred => {
                "deferred: a one-off run, behind every other kind of waiting work".to_string()
            }
            Seat::Ordinary => "ordinary".to_string(),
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
}

impl CheckSeat {
    /// The standing question this submission answers, when it answers one.
    pub fn purpose(&self) -> Option<&PurposeKey> {
        match self {
            CheckSeat::Cadence { purpose, .. } => Some(purpose),
            CheckSeat::Ordinary | CheckSeat::Deferred => None,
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
}
