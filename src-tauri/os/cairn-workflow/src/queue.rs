//! Pure admission over the stored queue order.

use std::collections::HashMap;

/// What an entry is doing, as its jobs' stored activity says. It numbers the
/// line of entries waiting for a seat; it never decides a seat.
pub use cairn_db::stored_status::jobs::Activity;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEntry {
    pub execution_id: String,
    pub thread_id: Option<String>,
    pub activity: Activity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueCaps {
    pub global: usize,
    pub per_thread: usize,
}

/// An entry's place against the limit that binds it. Places are one-based.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// Holds a seat: `place` among the seated entries counted by the binding
    /// limit, in list order, and that limit's size `of`. The binding limit is
    /// the one with less room left after this entry: its thread's, or the
    /// fleet's.
    Seat { place: usize, of: usize },
    /// Below the line and wanting a seat: its place among all such entries,
    /// in list order, which is the order they are seated in as seats free.
    Line { place: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueDecision {
    /// Holds a seat: above the running line.
    pub admitted: bool,
    /// `None` for an entry below the line that wants no seat: it takes no
    /// room until its work is due again.
    pub place: Option<Place>,
}

impl QueueDecision {
    /// Its place among those waiting for a seat, when it is one of them.
    pub fn in_line(&self) -> Option<usize> {
        match self.place {
            Some(Place::Line { place }) => Some(place),
            _ => None,
        }
    }
}

/// Seat the list by position alone. Walking it in order, an entry takes a
/// seat while the global cap and its thread's cap both have room; one whose
/// thread is full is passed over, so a later entry of another thread can
/// still be seated. Whatever an entry is doing (running, waiting on checks,
/// a batch, a provider limit, a person, or nothing) it holds its seat while
/// it is above the line, and anything below the line holds none. So a higher
/// entry, a move, or a lowered cap pushes the lowest seated entry out, and a
/// seat frees only when an entry leaves the list (resolved or parked) or a
/// cap rises. Zero caps honestly seat nothing.
///
/// Every seated entry carries its seat against the binding limit; the wanting
/// entries below the line share one line, numbered in list order.
///
/// Returns one decision per input entry in the same order, in expected linear
/// time and space bounded by the number of entries and distinct threads.
pub fn selection(entries: &[QueueEntry], caps: QueueCaps) -> Vec<QueueDecision> {
    let mut per_thread = HashMap::<&str, usize>::new();
    let mut global = 0;
    let mut in_line = 0;
    entries
        .iter()
        .map(|entry| {
            let thread_room = entry.thread_id.as_deref().is_none_or(|thread| {
                per_thread.get(thread).copied().unwrap_or(0) < caps.per_thread
            });
            if thread_room && global < caps.global {
                global += 1;
                let fleet = (global, caps.global);
                let (place, of) = match entry.thread_id.as_deref() {
                    Some(thread) => {
                        let seat = per_thread.entry(thread).or_default();
                        *seat += 1;
                        let own = (*seat, caps.per_thread);
                        let room = |(place, of): (usize, usize)| of - place;
                        if room(own) < room(fleet) {
                            own
                        } else {
                            fleet
                        }
                    }
                    None => fleet,
                };
                QueueDecision {
                    admitted: true,
                    place: Some(Place::Seat { place, of }),
                }
            } else {
                let place = (entry.activity == Activity::Wanting).then(|| {
                    in_line += 1;
                    Place::Line { place: in_line }
                });
                QueueDecision {
                    admitted: false,
                    place,
                }
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use Activity::{Active, Dormant, Wanting};

    fn doing(spec: &[(&str, Option<&str>, Activity)]) -> Vec<QueueEntry> {
        spec.iter()
            .map(|(id, thread, activity)| QueueEntry {
                execution_id: (*id).into(),
                thread_id: thread.map(str::to_owned),
                activity: *activity,
            })
            .collect()
    }

    /// Entries that all want a seat.
    fn entries(spec: &[(&str, Option<&str>)]) -> Vec<QueueEntry> {
        let wanting: Vec<_> = spec
            .iter()
            .map(|(id, thread)| (*id, *thread, Wanting))
            .collect();
        doing(&wanting)
    }

    fn admitted(entries: &[QueueEntry], caps: QueueCaps) -> Vec<&str> {
        entries
            .iter()
            .zip(selection(entries, caps))
            .filter(|(_, decision)| decision.admitted)
            .map(|(entry, _)| entry.execution_id.as_str())
            .collect()
    }

    const CAPS: QueueCaps = QueueCaps {
        global: 2,
        per_thread: 1,
    };

    #[test]
    fn the_first_entries_by_position_hold_the_seats() {
        let queue = entries(&[("a", None), ("b", None), ("c", None)]);
        assert_eq!(admitted(&queue, CAPS), ["a", "b"]);
        assert_eq!(selection(&queue, CAPS)[2].in_line(), Some(1));
    }

    #[test]
    fn a_full_thread_is_passed_over_and_the_next_thread_seated() {
        let caps = QueueCaps {
            global: 3,
            per_thread: 1,
        };
        let queue = entries(&[
            ("a1", Some("A")),
            ("a2", Some("A")),
            ("b1", Some("B")),
            ("u", None),
        ]);
        assert_eq!(admitted(&queue, caps), ["a1", "b1", "u"]);
        assert_eq!(selection(&queue, caps)[1].in_line(), Some(1));
    }

    #[test]
    fn an_entry_placed_higher_pushes_out_exactly_the_lowest_seated_one() {
        // Under the global cap: `new` above both seated entries unseats `b`.
        let queue = entries(&[("new", None), ("a", None), ("b", None)]);
        assert_eq!(admitted(&queue, CAPS), ["new", "a"]);
        // Under the thread cap: only the thread-mate goes; the fleet has room.
        let caps = QueueCaps {
            global: 3,
            per_thread: 1,
        };
        let queue = entries(&[("a-new", Some("A")), ("b", Some("B")), ("a-old", Some("A"))]);
        assert_eq!(admitted(&queue, caps), ["a-new", "b"]);
    }

    #[test]
    fn lowering_a_cap_unseats_from_the_bottom() {
        let queue = entries(&[("a", None), ("b", None), ("c", None)]);
        let three = QueueCaps {
            global: 3,
            per_thread: 3,
        };
        assert_eq!(admitted(&queue, three), ["a", "b", "c"]);
        let one = QueueCaps {
            global: 1,
            per_thread: 3,
        };
        assert_eq!(admitted(&queue, one), ["a"]);
        let lines: Vec<_> = selection(&queue, one)
            .iter()
            .map(QueueDecision::in_line)
            .collect();
        assert_eq!(lines, [None, Some(1), Some(2)]);
    }

    #[test]
    fn a_seat_reads_against_the_limit_with_less_room_whatever_it_waits_on() {
        let caps = QueueCaps {
            global: 25,
            per_thread: 4,
        };
        let queue = doing(&[
            ("review", Some("A"), Dormant),
            ("a1", Some("A"), Active),
            ("u1", None, Active),
            ("a2", Some("A"), Wanting),
            ("u2", None, Dormant),
        ]);
        let places: Vec<_> = selection(&queue, caps).iter().map(|d| d.place).collect();
        assert_eq!(
            places,
            [
                Some(Place::Seat { place: 1, of: 4 }),
                Some(Place::Seat { place: 2, of: 4 }),
                Some(Place::Seat { place: 3, of: 25 }),
                Some(Place::Seat { place: 3, of: 4 }),
                Some(Place::Seat { place: 5, of: 25 }),
            ]
        );
    }

    #[test]
    fn the_wanting_entries_below_the_line_share_one_line() {
        let queue = doing(&[
            ("a1", Some("A"), Dormant),
            ("u1", None, Active),
            ("a2", Some("A"), Wanting),
            ("review", None, Dormant),
            ("u2", None, Wanting),
            ("b1", Some("B"), Wanting),
        ]);
        let line: Vec<_> = selection(&queue, CAPS)
            .iter()
            .map(QueueDecision::in_line)
            .collect();
        assert_eq!(
            line,
            [None, None, Some(1), None, Some(2), Some(3)],
            "one line across threads; below the line, work not due takes no place"
        );
    }

    #[test]
    fn the_same_list_decides_the_same_seats() {
        let stored = entries(&[("a", Some("A")), ("b", Some("A")), ("u", None)]);
        assert_eq!(selection(&stored, CAPS), selection(&stored.clone(), CAPS));
        assert!(selection(&[], CAPS).is_empty());
    }

    #[test]
    fn zero_caps_seat_nothing() {
        let queue = entries(&[("a", Some("A")), ("u", None)]);
        let none = QueueCaps {
            global: 0,
            per_thread: 1,
        };
        assert!(admitted(&queue, none).is_empty());
        let no_thread_room = QueueCaps {
            global: 2,
            per_thread: 0,
        };
        assert_eq!(admitted(&queue, no_thread_room), ["u"]);
    }
}
