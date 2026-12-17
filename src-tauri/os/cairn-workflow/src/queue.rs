//! Pure admission over durable rank and seat membership.

/// What an entry is doing, as its jobs' stored activity says.
pub use cairn_db::stored_status::jobs::Activity;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEntry {
    pub execution_id: String,
    pub activity: Activity,
    pub incumbent: bool,
    pub move_intent: bool,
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

/// Input is eligible, nonparked entries in durable rank order. Partition
/// stably, then seat the first `cap`. A claim is competitive only while the
/// explicitly moved entry is ready; whether the move landed among the seats
/// is judged once, on the order the operator saw, when the intent is set.
pub fn selection(entries: &[QueueEntry], cap: usize) -> Vec<(&str, QueueDecision)> {
    let mut bands = [Vec::new(), Vec::new(), Vec::new()];
    for entry in entries {
        let due = entry.activity != Activity::Dormant;
        let claim = entry.move_intent && due;
        let band = if claim || (entry.incumbent && due) {
            0
        } else if entry.incumbent {
            1
        } else {
            2
        };
        bands[band].push(entry);
    }
    let mut in_line = 0;
    bands
        .into_iter()
        .flatten()
        .enumerate()
        .map(|(index, entry)| {
            let admitted = index < cap;
            let place = if admitted {
                Some(Place::Seat {
                    place: index + 1,
                    of: cap,
                })
            } else if entry.activity != Activity::Dormant {
                in_line += 1;
                Some(Place::Line { place: in_line })
            } else {
                None
            };
            (
                entry.execution_id.as_str(),
                QueueDecision { admitted, place },
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use Activity::{Active, Dormant, Wanting};

    fn entry(id: &str, activity: Activity, incumbent: bool) -> QueueEntry {
        QueueEntry {
            execution_id: id.into(),
            activity,
            incumbent,
            move_intent: false,
        }
    }

    fn seats(entries: &[QueueEntry], cap: usize) -> Vec<&str> {
        selection(entries, cap)
            .into_iter()
            .filter_map(|(id, decision)| decision.admitted.then_some(id))
            .collect()
    }

    #[test]
    fn only_an_inline_ready_move_can_take_a_seat_from_an_incumbent() {
        let mut queue = [
            entry("moved", Wanting, false),
            entry("wait-first", Dormant, true),
            entry("wait-last", Dormant, true),
            entry("running", Active, true),
        ];
        assert_eq!(seats(&queue, 3), ["running", "wait-first", "wait-last"]);
        queue[0].move_intent = true;
        assert_eq!(seats(&queue, 3), ["moved", "running", "wait-first"]);
        queue[0].activity = Dormant;
        assert_eq!(seats(&queue, 3), ["running", "wait-first", "wait-last"]);
        queue[0].activity = Wanting;
        queue[0].move_intent = false;
        queue.rotate_left(1);
        assert_eq!(seats(&queue, 3), ["running", "wait-first", "wait-last"]);
    }

    #[test]
    fn waking_changes_class_but_does_not_reclaim_a_seat() {
        let mut queue = [
            entry("lost", Dormant, false),
            entry("seated", Dormant, true),
            entry("running", Active, true),
            entry("new", Wanting, false),
        ];
        queue[0].activity = Wanting;
        assert_eq!(seats(&queue, 2), ["running", "seated"]);
        queue[1].activity = Wanting;
        assert_eq!(seats(&queue, 2), ["seated", "running"]);
        assert_eq!(seats(&queue, 3), ["seated", "running", "lost"]);
    }

    #[test]
    fn claim_displaces_last_working_entry_when_all_seats_are_working() {
        let mut moved = entry("moved", Wanting, false);
        moved.move_intent = true;
        let queue = [
            moved,
            entry("first", Active, true),
            entry("last", Active, true),
        ];
        assert_eq!(seats(&queue, 2), ["moved", "first"]);
        assert_eq!(selection(&queue, 2)[2].1.in_line(), Some(1));
    }

    #[test]
    fn cap_round_trip_refills_by_rank_not_displacement_history() {
        let mut moved = entry("m", Wanting, false);
        moved.move_intent = true;
        let mut queue = [moved, entry("w", Dormant, true), entry("r", Active, true)];
        assert_eq!(seats(&queue, 2), ["m", "r"]);
        queue[0].incumbent = true;
        queue[0].move_intent = false;
        queue[1].incumbent = false;
        assert_eq!(seats(&queue, 1), ["m"]);
        queue[2].incumbent = false;
        assert_eq!(seats(&queue, 2), ["m", "w"]);
    }

    #[test]
    fn zero_cap_and_line_numbering_skip_work_not_due() {
        let queue = [
            entry("idle", Dormant, false),
            entry("ready", Wanting, false),
            entry("running", Active, true),
        ];
        assert_eq!(seats(&queue, 1), ["running"]);
        let decisions = selection(&queue, 0);
        assert!(decisions.iter().all(|(_, decision)| !decision.admitted));
        assert_eq!(decisions[0].1.in_line(), Some(1));
        assert_eq!(decisions[1].1.in_line(), None);
        assert_eq!(decisions[2].1.in_line(), Some(2));
    }

    #[test]
    fn a_cap_cut_unseats_waiters_before_working_entries() {
        let queue = [
            entry("wait-high", Dormant, true),
            entry("run-high", Active, true),
            entry("wait-low", Dormant, true),
            entry("ready", Wanting, true),
            entry("run-low", Active, true),
        ];
        assert_eq!(seats(&queue, 5).len(), 5);
        assert_eq!(
            seats(&queue, 4),
            ["run-high", "ready", "run-low", "wait-high"]
        );
        assert_eq!(seats(&queue, 3), ["run-high", "ready", "run-low"]);
        assert_eq!(seats(&queue, 2), ["run-high", "ready"]);
        let cut = selection(&queue, 2);
        assert_eq!(cut[2], ("run-low", cut[2].1));
        assert_eq!(
            cut[2].1.in_line(),
            Some(1),
            "cut working work heads the line"
        );
        assert_eq!(
            cut[3].1.place, None,
            "a cut waiter takes no room in the line"
        );
    }
}
