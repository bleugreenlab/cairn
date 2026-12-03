//! Pure admission over the stored queue order.

/// What an entry is doing, as its jobs' stored activity says. It numbers the
/// line of entries waiting for a seat; it never decides a seat.
pub use cairn_db::stored_status::jobs::Activity;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEntry {
    pub execution_id: String,
    pub activity: Activity,
}

/// An entry's place against the fleet cap. Places are one-based.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    /// Holds a seat: `place` among the seated entries, in list order, of the
    /// fleet cap's `of` seats.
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

/// Seat the list by position alone: the first `cap` entries hold the seats.
/// Whatever an entry is doing (running, waiting on checks, a batch, a
/// provider limit, a person, or nothing) it holds its seat while it is above
/// the line, and anything below the line holds none. So a higher entry, a
/// move, or a lowered cap pushes the lowest seated entry out, and a seat frees
/// only when an entry leaves the list (resolved or parked) or the cap rises.
/// A zero cap honestly seats nothing. No thread has a limit of its own: a
/// thread orders its children with `after:` gates, not with seats.
///
/// Every seated entry carries its seat against the cap; the wanting entries
/// below the line share one line, numbered in list order.
///
/// Returns one decision per input entry in the same order.
pub fn selection(entries: &[QueueEntry], cap: usize) -> Vec<QueueDecision> {
    let mut seated = 0;
    let mut in_line = 0;
    entries
        .iter()
        .map(|entry| {
            if seated < cap {
                seated += 1;
                QueueDecision {
                    admitted: true,
                    place: Some(Place::Seat {
                        place: seated,
                        of: cap,
                    }),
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

    fn doing(spec: &[(&str, Activity)]) -> Vec<QueueEntry> {
        spec.iter()
            .map(|(id, activity)| QueueEntry {
                execution_id: (*id).into(),
                activity: *activity,
            })
            .collect()
    }

    /// Entries that all want a seat.
    fn entries(ids: &[&str]) -> Vec<QueueEntry> {
        let wanting: Vec<_> = ids.iter().map(|id| (*id, Wanting)).collect();
        doing(&wanting)
    }

    fn admitted(entries: &[QueueEntry], cap: usize) -> Vec<&str> {
        entries
            .iter()
            .zip(selection(entries, cap))
            .filter(|(_, decision)| decision.admitted)
            .map(|(entry, _)| entry.execution_id.as_str())
            .collect()
    }

    const CAP: usize = 2;

    #[test]
    fn the_first_entries_by_position_hold_the_seats() {
        let queue = entries(&["a", "b", "c"]);
        assert_eq!(admitted(&queue, CAP), ["a", "b"]);
        assert_eq!(selection(&queue, CAP)[2].in_line(), Some(1));
    }

    #[test]
    fn an_entry_placed_higher_pushes_out_exactly_the_lowest_seated_one() {
        let queue = entries(&["new", "a", "b"]);
        assert_eq!(admitted(&queue, CAP), ["new", "a"]);
    }

    #[test]
    fn lowering_a_cap_unseats_from_the_bottom() {
        let queue = entries(&["a", "b", "c"]);
        assert_eq!(admitted(&queue, 3), ["a", "b", "c"]);
        assert_eq!(admitted(&queue, 1), ["a"]);
        let lines: Vec<_> = selection(&queue, 1)
            .iter()
            .map(QueueDecision::in_line)
            .collect();
        assert_eq!(lines, [None, Some(1), Some(2)]);
    }

    #[test]
    fn the_wanting_entries_below_the_line_share_one_line() {
        let queue = doing(&[
            ("a1", Dormant),
            ("u1", Active),
            ("a2", Wanting),
            ("review", Dormant),
            ("u2", Wanting),
            ("b1", Wanting),
        ]);
        let line: Vec<_> = selection(&queue, CAP)
            .iter()
            .map(QueueDecision::in_line)
            .collect();
        assert_eq!(
            line,
            [None, None, Some(1), None, Some(2), Some(3)],
            "one line; below the line, work not due takes no place"
        );
    }

    #[test]
    fn the_same_list_decides_the_same_seats() {
        let stored = entries(&["a", "b", "u"]);
        assert_eq!(selection(&stored, CAP), selection(&stored.clone(), CAP));
        assert!(selection(&[], CAP).is_empty());
    }

    #[test]
    fn zero_caps_seat_nothing() {
        assert!(admitted(&entries(&["a", "u"]), 0).is_empty());
    }
}
