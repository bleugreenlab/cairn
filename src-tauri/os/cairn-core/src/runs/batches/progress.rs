use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use cairn_common::batch_progress::{ProgressFields, ProgressSnapshot, ProgressView};
use serde::{Deserialize, Serialize};

use crate::fleet::batch_progress::SampledProgress;

pub const EVENT: &str = "batch-progress";
pub const MAX_ITEMS: usize = 64;
// WHY: an unchanged live item is re-sent so a surface can tell a quiet
// script from a silent machine.
pub const KEEPALIVE_MS: u64 = 10_000;
pub const STALE_AFTER_MS: u64 = 30_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemProgress {
    pub item: u32,
    pub live: bool,
    pub received_at_ms: u64,
    pub snapshot: ProgressSnapshot,
}

impl ItemProgress {
    pub fn view(&self, now_ms: u64) -> ProgressView {
        ProgressView::at(self.snapshot.clone(), self.received_at_ms, now_ms)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Emission {
    Live(u32, ProgressView),
    Cleared(u32),
}

impl Emission {
    pub fn item(&self) -> u32 {
        match self {
            Self::Live(item, _) | Self::Cleared(item) => *item,
        }
    }

    pub fn payload(&self, uri: &str) -> serde_json::Value {
        let progress = match self {
            Self::Live(_, view) => serde_json::to_value(view).unwrap_or_default(),
            Self::Cleared(_) => serde_json::Value::Null,
        };
        serde_json::json!({ "uri": uri, "progress": progress })
    }
}

type Shown = Vec<(u32, bool, ProgressFields, u64)>;

#[derive(Default)]
pub struct Tracker {
    held: BTreeMap<u32, ItemProgress>,
    emitted_at: HashMap<u32, u64>,
    persisted: Option<Shown>,
    finished: bool,
}

impl Tracker {
    // WHY: resuming from the row keeps the last progress of an item that
    // ended before this process started.
    pub fn resumed(stored: Vec<ItemProgress>) -> Self {
        let mut tracker = Self {
            held: stored.into_iter().map(|item| (item.item, item)).collect(),
            ..Self::default()
        };
        tracker.persisted = Some(tracker.shown());
        tracker
    }

    pub fn observe(&mut self, sampled: Option<&SampledProgress>, now_ms: u64) -> Vec<Emission> {
        if self.finished {
            return Vec::new();
        }
        let mut changed = HashSet::new();
        let mut emissions = Vec::new();
        if let Some(sampled) = sampled {
            let mut present = HashSet::new();
            for reported in &sampled.items {
                let Some(item) = super::checks::run_item_index(&reported.stream_id)
                    .and_then(|index| u32::try_from(index).ok())
                else {
                    continue;
                };
                present.insert(item);
                let existing = self.held.get(&item);
                if existing.is_some_and(|held| held.received_at_ms >= sampled.received_at_ms) {
                    continue;
                }
                if existing.is_none() && self.held.len() >= MAX_ITEMS {
                    continue;
                }
                let differs = existing.is_none_or(|held| {
                    !held.live
                        || held.snapshot.fields != reported.snapshot.fields
                        || held.snapshot.written_at_unix_ms != reported.snapshot.written_at_unix_ms
                });
                self.held.insert(
                    item,
                    ItemProgress {
                        item,
                        live: true,
                        received_at_ms: sampled.received_at_ms,
                        snapshot: reported.snapshot.clone(),
                    },
                );
                if differs {
                    changed.insert(item);
                }
            }
            // WHY: An item a newer sample no longer carries has exited. One that
            // only stopped being sampled stays live and ages instead.
            for (item, held) in &mut self.held {
                if held.live
                    && !present.contains(item)
                    && held.received_at_ms < sampled.received_at_ms
                {
                    held.live = false;
                    self.emitted_at.remove(item);
                    emissions.push(Emission::Cleared(*item));
                }
            }
        }
        for (item, held) in self.held.iter().filter(|(_, held)| held.live) {
            let due = changed.contains(item)
                || self
                    .emitted_at
                    .get(item)
                    .is_none_or(|at| now_ms.saturating_sub(*at) >= KEEPALIVE_MS);
            if due {
                emissions.push(Emission::Live(*item, held.view(now_ms)));
                self.emitted_at.insert(*item, now_ms);
            }
        }
        emissions
    }

    pub fn finish(&mut self) -> Vec<Emission> {
        self.finished = true;
        self.emitted_at.clear();
        self.held
            .values_mut()
            .map(|held| {
                held.live = false;
                Emission::Cleared(held.item)
            })
            .collect()
    }

    // WHY: only a change in what the row shows writes it; the sample and
    // receipt times alone would rewrite it on every look.
    pub fn to_persist(&self) -> Option<String> {
        if self.held.is_empty() || self.persisted.as_ref() == Some(&self.shown()) {
            return None;
        }
        serde_json::to_string(&self.items()).ok()
    }

    pub fn persisted(&mut self) {
        self.persisted = Some(self.shown());
    }

    pub fn items(&self) -> Vec<ItemProgress> {
        self.held.values().cloned().collect()
    }

    fn shown(&self) -> Shown {
        self.held
            .values()
            .map(|held| {
                (
                    held.item,
                    held.live,
                    held.snapshot.fields.clone(),
                    held.snapshot.written_at_unix_ms,
                )
            })
            .collect()
    }
}

static LIVE: LazyLock<Mutex<HashMap<String, Vec<ItemProgress>>>> = LazyLock::new(Default::default);

pub(crate) fn publish(request_id: &str, items: Vec<ItemProgress>) {
    let mut live = LIVE.lock().unwrap_or_else(|p| p.into_inner());
    if items.is_empty() {
        live.remove(request_id);
    } else {
        live.insert(request_id.to_owned(), items);
    }
}

pub(crate) fn forget(request_id: &str) {
    LIVE.lock()
        .unwrap_or_else(|p| p.into_inner())
        .remove(request_id);
}

pub fn live(request_id: &str) -> Option<Vec<ItemProgress>> {
    LIVE.lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(request_id)
        .cloned()
}

pub fn brief_suffix(request_id: &str) -> String {
    let live: Vec<ItemProgress> = live(request_id)
        .unwrap_or_default()
        .into_iter()
        .filter(|item| item.live)
        .collect();
    let Some(first) = live.first() else {
        return String::new();
    };
    let brief = first.snapshot.fields.brief();
    if brief.is_empty() {
        return String::new();
    }
    match live.len() - 1 {
        0 => format!(" · {brief}"),
        more => format!(" · {brief} (+{more})"),
    }
}

pub fn current(request_id: &str, stored: Option<&str>) -> Vec<ItemProgress> {
    live(request_id).unwrap_or_else(|| {
        stored
            .and_then(|json| serde_json::from_str(json).ok())
            .unwrap_or_default()
    })
}

pub fn output_uris(json: &str) -> HashMap<u32, String> {
    serde_json::from_str::<HashMap<String, String>>(json)
        .map(|uris| {
            uris.into_iter()
                .filter_map(|(item, uri)| Some((item.parse().ok()?, uri)))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::batch_progress::BatchItemProgress;

    fn reported(item: u32, phase: &str, written: u64, sampled: u64) -> BatchItemProgress {
        BatchItemProgress {
            request_id: "r".into(),
            attempt_id: "a".into(),
            stream_id: format!("toolu_1:{item}"),
            snapshot: ProgressSnapshot {
                fields: ProgressFields {
                    phase: Some(phase.into()),
                    current: Some(1),
                    total: Some(4),
                    ..Default::default()
                },
                written_at_unix_ms: written,
                sampled_at_unix_ms: sampled,
            },
        }
    }

    fn sample(received_at_ms: u64, items: Vec<BatchItemProgress>) -> SampledProgress {
        SampledProgress {
            received_at_ms,
            items,
        }
    }

    #[test]
    fn a_change_is_written_once_and_a_new_sample_time_alone_is_not_a_change() {
        let mut tracker = Tracker::default();
        assert_eq!(
            tracker.to_persist(),
            None,
            "nothing reported, nothing written"
        );
        tracker.observe(Some(&sample(1_000, vec![reported(0, "a", 10, 20)])), 1_000);
        let first = tracker.to_persist().expect("the first report is written");
        assert!(first.contains("\"phase\":\"a\""));
        tracker.persisted();
        tracker.observe(Some(&sample(6_000, vec![reported(0, "a", 10, 25)])), 6_000);
        assert_eq!(tracker.to_persist(), None);
        tracker.observe(
            Some(&sample(11_000, vec![reported(0, "b", 30, 30)])),
            11_000,
        );
        assert!(tracker.to_persist().is_some());
    }

    #[test]
    fn an_item_that_exits_first_is_cleared_once_and_kept_as_its_last_progress() {
        let mut tracker = Tracker::default();
        let both = sample(
            1_000,
            vec![reported(0, "a", 10, 20), reported(1, "b", 10, 20)],
        );
        let emitted = tracker.observe(Some(&both), 1_000);
        assert_eq!(emitted.len(), 2);

        let only_second = sample(6_000, vec![reported(1, "b", 10, 25)]);
        let emitted = tracker.observe(Some(&only_second), 6_000);
        assert_eq!(emitted, vec![Emission::Cleared(0)]);

        let later = sample(16_000, vec![reported(1, "b", 10, 35)]);
        let emitted = tracker.observe(Some(&later), 16_000);
        assert_eq!(emitted.iter().map(Emission::item).collect::<Vec<_>>(), [1]);

        let items = tracker.items();
        assert!(!items[0].live);
        assert_eq!(items[0].snapshot.fields.phase.as_deref(), Some("a"));
        assert!(items[1].live);
    }

    #[test]
    fn an_item_whose_machine_stops_sampling_stays_live_and_ages() {
        let mut tracker = Tracker::default();
        let last = sample(1_000, vec![reported(0, "a", 900, 1_000)]);
        tracker.observe(Some(&last), 1_000);
        tracker.observe(Some(&last), 50_000);
        let emitted = tracker.observe(None, 62_000);
        let [Emission::Live(0, view)] = emitted.as_slice() else {
            panic!("a keepalive of the still-live item: {emitted:?}");
        };
        assert_eq!(view.since_sample_ms, 61_000);
        assert!(view.since_sample_ms > STALE_AFTER_MS);
        assert!(tracker.items()[0].live);
    }

    #[test]
    fn ages_come_from_the_runners_clock_whatever_the_executors_says() {
        for skew in [-120_000_i64, 0, 120_000] {
            let at = |ms: u64| (ms as i64 + skew + 1_000_000) as u64;
            let mut tracker = Tracker::default();
            let emitted = tracker.observe(
                Some(&sample(5_000, vec![reported(0, "a", at(1_000), at(4_000))])),
                8_000,
            );
            let [Emission::Live(0, view)] = emitted.as_slice() else {
                panic!("{emitted:?}");
            };
            assert_eq!(view.since_sample_ms, 3_000, "skew {skew}");
            assert_eq!(view.since_write_ms, 6_000, "skew {skew}");
        }
    }

    #[test]
    fn the_end_clears_every_item_and_keeps_the_final_snapshot() {
        let mut tracker = Tracker::default();
        tracker.observe(Some(&sample(1_000, vec![reported(0, "a", 10, 20)])), 1_000);
        tracker.persisted();
        assert_eq!(tracker.finish(), vec![Emission::Cleared(0)]);
        let json = tracker.to_persist().expect("the end is written");
        let stored: Vec<ItemProgress> = serde_json::from_str(&json).unwrap();
        assert!(!stored[0].live);
        assert_eq!(stored[0].snapshot.fields.phase.as_deref(), Some("a"));
        assert!(tracker
            .observe(Some(&sample(9_000, vec![reported(0, "z", 1, 1)])), 9_000)
            .is_empty());
    }

    #[test]
    fn a_resumed_tracker_keeps_an_item_that_ended_before_the_restart() {
        let stored = vec![
            ItemProgress {
                item: 0,
                live: false,
                received_at_ms: 500,
                snapshot: reported(0, "done", 1, 2).snapshot,
            },
            ItemProgress {
                item: 1,
                live: true,
                received_at_ms: 500,
                snapshot: reported(1, "b", 1, 2).snapshot,
            },
        ];
        let mut tracker = Tracker::resumed(stored);
        assert_eq!(tracker.to_persist(), None, "resuming writes nothing");
        let emitted = tracker.observe(Some(&sample(9_000, vec![reported(1, "b2", 50, 60)])), 9_000);
        assert_eq!(emitted.iter().map(Emission::item).collect::<Vec<_>>(), [1]);
        let json = tracker.to_persist().expect("item 2 moved");
        let stored: Vec<ItemProgress> = serde_json::from_str(&json).unwrap();
        assert_eq!(stored.len(), 2, "{json}");
        assert!(!stored[0].live);
        assert_eq!(stored[0].snapshot.fields.phase.as_deref(), Some("done"));
        assert!(stored[1].live);
        assert_eq!(stored[1].snapshot.fields.phase.as_deref(), Some("b2"));
    }

    #[test]
    fn the_event_names_the_items_output_address() {
        let uris = output_uris(r#"{"0":"cairn://p/prj/1/1/builder/batches/r/items/0/output"}"#);
        let uri = &uris[&0];
        let payload = Emission::Cleared(0).payload(uri);
        assert_eq!(payload, serde_json::json!({"uri": uri, "progress": null}));
    }
}
