//! Pure admission over the stored queue order and what each entry is doing.

use std::collections::HashMap;

/// What an entry is doing, as its jobs' stored activity says.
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
    /// Wanting and given no seat: its place among the entries ahead of it
    /// held by the same limit (its thread's when the thread is full, else the
    /// fleet's), counting itself.
    Line { place: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueDecision {
    /// Holds a seat: active, or wanting and given a free one.
    pub admitted: bool,
    /// `None` for a dormant entry: it takes no room under either limit.
    pub place: Option<Place>,
}

impl QueueDecision {
    /// Its place among those waiting for a seat under the limit holding it.
    pub fn in_line(&self) -> Option<usize> {
        match self.place {
            Some(Place::Line { place }) => Some(place),
            _ => None,
        }
    }
}

/// Seat the list. Every active entry holds a seat and counts against both
/// caps, even past them: running work is never cut to make room. The seats
/// left, globally and in each thread, go to wanting entries in list order. A
/// dormant entry takes none. Zero caps honestly seat no wanting entry.
///
/// Returns one decision per input entry in the same order, in expected linear
/// time and space bounded by the number of entries and distinct threads.
pub fn selection(entries: &[QueueEntry], caps: QueueCaps) -> Vec<QueueDecision> {
    let mut per_thread = HashMap::<&str, usize>::new();
    let mut global = 0;
    for entry in entries
        .iter()
        .filter(|entry| entry.activity == Activity::Active)
    {
        global += 1;
        if let Some(thread) = entry.thread_id.as_deref() {
            *per_thread.entry(thread).or_default() += 1;
        }
    }
    let mut fleet_line = 0;
    let mut thread_line = HashMap::<&str, usize>::new();
    let mut decisions: Vec<QueueDecision> = entries
        .iter()
        .map(|entry| match entry.activity {
            Activity::Active => QueueDecision {
                admitted: true,
                place: None,
            },
            Activity::Dormant => QueueDecision {
                admitted: false,
                place: None,
            },
            Activity::Wanting => {
                let thread_room = entry.thread_id.as_deref().is_none_or(|thread| {
                    per_thread.get(thread).copied().unwrap_or(0) < caps.per_thread
                });
                if thread_room && global < caps.global {
                    global += 1;
                    if let Some(thread) = entry.thread_id.as_deref() {
                        *per_thread.entry(thread).or_default() += 1;
                    }
                    QueueDecision {
                        admitted: true,
                        place: None,
                    }
                } else {
                    let place = match entry.thread_id.as_deref() {
                        Some(thread) if !thread_room => {
                            let line = thread_line.entry(thread).or_default();
                            *line += 1;
                            *line
                        }
                        _ => {
                            fleet_line += 1;
                            fleet_line
                        }
                    };
                    QueueDecision {
                        admitted: false,
                        place: Some(Place::Line { place }),
                    }
                }
            }
        })
        .collect();
    // Seated places, in list order, once every seat is known.
    let mut fleet_seat = 0;
    let mut thread_seat = HashMap::<&str, usize>::new();
    for (entry, decision) in entries.iter().zip(decisions.iter_mut()) {
        if !decision.admitted {
            continue;
        }
        fleet_seat += 1;
        let fleet = (fleet_seat, caps.global);
        let (place, of) = match entry.thread_id.as_deref() {
            Some(thread) => {
                let seat = thread_seat.entry(thread).or_default();
                *seat += 1;
                let room = |(place, of): (usize, usize)| of as i64 - place as i64;
                let own = (*seat, caps.per_thread);
                if room(own) < room(fleet) {
                    own
                } else {
                    fleet
                }
            }
            None => fleet,
        };
        decision.place = Some(Place::Seat { place, of });
    }
    decisions
}

#[cfg(test)]
mod tests {
    use super::*;
    use Activity::{Active, Dormant, Wanting};

    fn entries(spec: &[(&str, Option<&str>, Activity)]) -> Vec<QueueEntry> {
        spec.iter()
            .map(|(id, thread, activity)| QueueEntry {
                execution_id: (*id).into(),
                thread_id: thread.map(str::to_owned),
                activity: *activity,
            })
            .collect()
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
    fn a_dormant_entry_holds_no_seat_and_keeps_its_place() {
        let queue = entries(&[
            ("old-review", None, Dormant),
            ("old-check", None, Dormant),
            ("a", Some("A"), Wanting),
            ("b", Some("B"), Wanting),
            ("c", Some("C"), Wanting),
        ]);
        assert_eq!(admitted(&queue, CAPS), ["a", "b"]);
        let decisions = selection(&queue, CAPS);
        assert_eq!(decisions[0].place, None, "a dormant entry takes no room");
        assert_eq!(decisions[4].in_line(), Some(1));
    }

    #[test]
    fn a_held_place_counts_only_work_held_by_the_same_limit() {
        let caps = QueueCaps {
            global: 3,
            per_thread: 2,
        };
        let queue = entries(&[
            ("review-1", Some("A"), Dormant),
            ("run-1", Some("A"), Active),
            ("review-2", None, Dormant),
            ("run-2", Some("B"), Active),
            ("run-3", None, Active),
            ("first", Some("C"), Wanting),
            ("review-3", Some("D"), Dormant),
            ("second", None, Wanting),
            ("third", Some("D"), Wanting),
        ]);
        let decisions = selection(&queue, caps);
        let line: Vec<_> = decisions.iter().map(QueueDecision::in_line).collect();
        assert_eq!(
            line,
            [
                None,
                None,
                None,
                None,
                None,
                Some(1),
                None,
                Some(2),
                Some(3)
            ],
            "the fleet is full: the third held entry is third, whatever sorts above it"
        );
        // A full thread holds its own line, apart from the fleet's.
        let thread_full = entries(&[
            ("a-runs", Some("A"), Active),
            ("a-runs-too", Some("A"), Active),
            ("a-held", Some("A"), Wanting),
            ("u-held", None, Wanting),
        ]);
        let decisions = selection(
            &thread_full,
            QueueCaps {
                global: 2,
                per_thread: 2,
            },
        );
        assert_eq!(decisions[2].in_line(), Some(1));
        assert_eq!(decisions[3].in_line(), Some(1));
    }

    #[test]
    fn a_seat_reads_against_the_limit_with_less_room() {
        let caps = QueueCaps {
            global: 25,
            per_thread: 4,
        };
        let queue = entries(&[
            ("review", Some("A"), Dormant),
            ("a1", Some("A"), Active),
            ("u1", None, Active),
            ("a2", Some("A"), Wanting),
            ("u2", None, Wanting),
        ]);
        let places: Vec<_> = selection(&queue, caps).iter().map(|d| d.place).collect();
        assert_eq!(
            places,
            [
                None,
                Some(Place::Seat { place: 1, of: 4 }),
                Some(Place::Seat { place: 2, of: 25 }),
                Some(Place::Seat { place: 2, of: 4 }),
                Some(Place::Seat { place: 4, of: 25 }),
            ]
        );
    }

    #[test]
    fn an_active_entry_keeps_its_seat_and_is_never_cut_for_one_above_it() {
        // `waiting` was dormant and a person just acted on it: it wants a
        // seat, sits above both active entries, and still waits for a free one.
        let queue = entries(&[
            ("waiting", None, Wanting),
            ("on-its-check", None, Active),
            ("working", None, Active),
        ]);
        assert_eq!(admitted(&queue, CAPS), ["on-its-check", "working"]);
        assert_eq!(selection(&queue, CAPS)[0].in_line(), Some(1));
        // Active work past a lowered cap keeps running; nothing new starts.
        let lowered = QueueCaps {
            global: 1,
            per_thread: 1,
        };
        assert_eq!(admitted(&queue, lowered), ["on-its-check", "working"]);
    }

    #[test]
    fn a_woken_entry_takes_the_next_free_seat_by_its_place() {
        let queue = entries(&[
            ("resumed", None, Wanting),
            ("running", None, Active),
            ("filed-later", None, Wanting),
        ]);
        assert_eq!(admitted(&queue, CAPS), ["resumed", "running"]);
        assert_eq!(selection(&queue, CAPS)[2].in_line(), Some(1));
    }

    #[test]
    fn active_entries_fill_their_thread_before_a_wanting_one_is_seated() {
        let caps = QueueCaps {
            global: 3,
            per_thread: 1,
        };
        let queue = entries(&[
            ("a-wants", Some("A"), Wanting),
            ("a-runs", Some("A"), Active),
            ("b-wants", Some("B"), Wanting),
            ("u", None, Wanting),
        ]);
        assert_eq!(admitted(&queue, caps), ["a-runs", "b-wants", "u"]);
        assert_eq!(selection(&queue, caps)[0].in_line(), Some(1));
    }

    #[test]
    fn the_same_list_and_activity_decide_the_same_seats() {
        let stored = entries(&[
            ("a", Some("A"), Wanting),
            ("b", Some("A"), Active),
            ("u", None, Dormant),
        ]);
        assert_eq!(selection(&stored, CAPS), selection(&stored.clone(), CAPS));
        assert!(selection(&[], CAPS).is_empty());
    }

    #[test]
    fn zero_caps_seat_no_wanting_entry() {
        let queue = entries(&[("a", Some("A"), Wanting), ("u", None, Wanting)]);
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
