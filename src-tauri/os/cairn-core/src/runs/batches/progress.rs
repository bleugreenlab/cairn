mod series;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use cairn_common::batch_progress::{ProgressFields, ProgressSnapshot, ProgressView};
use serde::{Deserialize, Serialize};

use cairn_fleet::batch_progress::SampledProgress;
pub use series::{
    Axis, MetricSeries, SeriesDelta, SeriesPoint, SeriesView, MAX_POINTS, MAX_SERIES_ITEMS,
};

pub const EVENT: &str = "batch-progress";
pub const MAX_ITEMS: usize = 64;
// WHY: an unchanged live item is re-sent so a surface can tell a quiet
// script from a silent machine.
pub const KEEPALIVE_MS: u64 = 10_000;
pub const STALE_AFTER_MS: u64 = 30_000;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemProgress {
    pub item: u32,
    pub live: bool,
    pub received_at_ms: u64,
    pub snapshot: ProgressSnapshot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub series: Option<MetricSeries>,
}

impl ItemProgress {
    pub fn view(&self, now_ms: u64) -> ProgressView {
        ProgressView::at(self.snapshot.clone(), self.received_at_ms, now_ms)
    }

    pub fn series_view(&self) -> Option<SeriesView> {
        self.series
            .as_ref()
            .map(|series| series.view(&self.snapshot.fields, self.snapshot.written_at_unix_ms))
    }

    fn series_delta(&self, accepted: bool) -> Option<Box<SeriesDelta>> {
        self.series.as_ref().map(|series| {
            Box::new(series.delta(
                accepted,
                &self.snapshot.fields,
                self.snapshot.written_at_unix_ms,
            ))
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Emission {
    Live(u32, ProgressView, Option<Box<SeriesDelta>>),
    Cleared(u32),
}

impl Emission {
    pub fn item(&self) -> u32 {
        match self {
            Self::Live(item, ..) | Self::Cleared(item) => *item,
        }
    }

    pub fn payload(&self, uri: &str) -> serde_json::Value {
        match self {
            Self::Live(_, view, series) => {
                let mut payload = serde_json::json!({
                    "uri": uri,
                    "progress": serde_json::to_value(view).unwrap_or_default(),
                });
                if let Some(series) = series {
                    payload["series"] = serde_json::to_value(series).unwrap_or_default();
                }
                payload
            }
            Self::Cleared(_) => serde_json::json!({ "uri": uri, "progress": null }),
        }
    }
}

type Shown = Vec<(u32, bool, ProgressFields, u64, Option<(u64, u64)>)>;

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
        let mut accepted = HashSet::new();
        let mut emissions = Vec::new();
        if let Some(sampled) = sampled {
            let mut present = HashSet::new();
            for reported in &sampled.items {
                let Some(item) = cairn_common::run_contract::run_item_index(&reported.stream_id)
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
                let mut snapshot = reported.snapshot.clone();
                snapshot.fields = snapshot.fields.bounded();
                let new_write = existing.is_none_or(|held| {
                    held.snapshot.written_at_unix_ms != snapshot.written_at_unix_ms
                });
                let differs = new_write
                    || existing
                        .is_none_or(|held| !held.live || held.snapshot.fields != snapshot.fields);
                let with_series = self
                    .held
                    .values()
                    .filter(|held| held.series.is_some())
                    .count();
                let mut series = self.held.get_mut(&item).and_then(|held| held.series.take());
                if new_write && !snapshot.fields.metrics.is_empty() {
                    if series.is_none() && with_series < MAX_SERIES_ITEMS {
                        series = Some(MetricSeries::start(snapshot.written_at_unix_ms));
                    }
                    if let Some(series) = &mut series {
                        if series.record(&snapshot.fields, snapshot.written_at_unix_ms) {
                            accepted.insert(item);
                        }
                    }
                }
                self.held.insert(
                    item,
                    ItemProgress {
                        item,
                        live: true,
                        received_at_ms: sampled.received_at_ms,
                        snapshot,
                        series,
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
                emissions.push(Emission::Live(
                    *item,
                    held.view(now_ms),
                    held.series_delta(accepted.contains(item)),
                ));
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
                    held.series.as_ref().map(MetricSeries::stamp),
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

pub fn item_series(request_id: &str, item: u32, stored: Option<&str>) -> Option<SeriesView> {
    current(request_id, stored)
        .into_iter()
        .find(|held| held.item == item)?
        .series_view()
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
        let [Emission::Live(0, view, None)] = emitted.as_slice() else {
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
            let [Emission::Live(0, view, None)] = emitted.as_slice() else {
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
                series: None,
            },
            ItemProgress {
                item: 1,
                live: true,
                received_at_ms: 500,
                snapshot: reported(1, "b", 1, 2).snapshot,
                series: None,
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

    fn metered(item: u32, step: u64, written: u64, received: u64) -> BatchItemProgress {
        let mut progress = reported(item, "train", written, received);
        progress.snapshot.fields.current = Some(step);
        progress.snapshot.fields.total = None;
        progress.snapshot.fields.metrics = [("loss".to_owned(), 1.0 / (step + 1) as f64)].into();
        progress
    }

    fn series_of(tracker: &Tracker, item: u32) -> Option<SeriesView> {
        tracker
            .items()
            .into_iter()
            .find(|held| held.item == item)?
            .series_view()
    }

    #[test]
    fn only_a_new_write_adds_a_point_and_only_that_emission_carries_it() {
        let mut tracker = Tracker::default();
        let emitted = tracker.observe(Some(&sample(1_000, vec![metered(0, 0, 900, 1_000)])), 1_000);
        let [Emission::Live(0, _, Some(delta))] = emitted.as_slice() else {
            panic!("{emitted:?}");
        };
        assert_eq!(delta.seq, 1);
        assert_eq!(delta.point.as_ref().map(|point| point.x), Some(0));
        tracker.persisted();

        let emitted = tracker.observe(
            Some(&sample(6_000, vec![metered(0, 0, 900, 6_000)])),
            12_000,
        );
        let [Emission::Live(0, _, Some(keepalive))] = emitted.as_slice() else {
            panic!("a keepalive still carries the series head: {emitted:?}");
        };
        assert_eq!(keepalive.point, None);
        assert_eq!(keepalive.seq, 1);
        assert_eq!(tracker.to_persist(), None, "a resample of one write");
        assert_eq!(series_of(&tracker, 0).unwrap().x, [0]);

        let emitted = tracker.observe(
            Some(&sample(13_000, vec![metered(0, 5, 5_900, 13_000)])),
            13_000,
        );
        let [Emission::Live(0, _, Some(delta))] = emitted.as_slice() else {
            panic!("{emitted:?}");
        };
        assert_eq!(delta.point.as_ref().map(|point| point.x), Some(5));
        let payload = emitted[0].payload("u");
        assert_eq!(payload["series"]["point"]["values"]["loss"], 0.166667);
        assert!(tracker.to_persist().is_some());
        assert_eq!(series_of(&tracker, 0).unwrap().x, [0, 5]);
    }

    #[test]
    fn an_item_without_metrics_carries_no_series() {
        let mut tracker = Tracker::default();
        let emitted = tracker.observe(Some(&sample(1_000, vec![reported(0, "a", 10, 20)])), 1_000);
        assert!(matches!(emitted.as_slice(), [Emission::Live(0, _, None)]));
        let payload = emitted[0].payload("u");
        assert!(payload.get("series").is_none(), "{payload}");
        assert!(!tracker.to_persist().unwrap().contains("series"));
    }

    #[test]
    fn only_the_first_four_metered_items_keep_a_series() {
        let mut tracker = Tracker::default();
        let items = (0..5).map(|item| metered(item, 1, 900, 1_000)).collect();
        tracker.observe(Some(&sample(1_000, items)), 1_000);
        for item in 0..4 {
            assert!(series_of(&tracker, item).is_some(), "item {item}");
        }
        let fifth = &tracker.items()[4];
        assert!(fifth.series.is_none());
        assert_eq!(
            fifth.snapshot.fields.metrics.len(),
            1,
            "it keeps its latest values"
        );
    }

    #[test]
    fn a_resumed_tracker_continues_the_series_the_dead_one_held() {
        let feed = |tracker: &mut Tracker, writes: std::ops::Range<u64>| {
            for write in writes {
                let at = 1_000 + write * 5_000;
                tracker.observe(Some(&sample(at, vec![metered(0, write, at - 100, at)])), at);
            }
        };
        let mut whole = Tracker::default();
        feed(&mut whole, 0..400);

        let mut first = Tracker::default();
        feed(&mut first, 0..250);
        let stored: Vec<ItemProgress> = serde_json::from_str(&first.to_persist().unwrap()).unwrap();
        let mut resumed = Tracker::resumed(stored);
        assert_eq!(resumed.to_persist(), None);
        feed(&mut resumed, 250..400);

        assert_eq!(series_of(&resumed, 0), series_of(&whole, 0));
        let view = series_of(&whole, 0).unwrap();
        assert_eq!(view.seq, 400);
        assert_eq!(view.stride, 4);
        assert!(view.x.len() <= MAX_POINTS);
    }

    #[test]
    fn a_bounded_snapshot_is_what_the_runner_keeps() {
        let mut progress = metered(0, 1, 900, 1_000);
        progress
            .snapshot
            .fields
            .metrics
            .insert("bad".into(), f64::NAN);
        let mut tracker = Tracker::default();
        tracker.observe(Some(&sample(1_000, vec![progress])), 1_000);
        assert!(!tracker.items()[0]
            .snapshot
            .fields
            .metrics
            .contains_key("bad"));
    }

    #[test]
    fn the_event_names_the_items_output_address() {
        let uris = output_uris(r#"{"0":"cairn://p/prj/1/1/builder/batches/r/items/0/output"}"#);
        let uri = &uris[&0];
        let payload = Emission::Cleared(0).payload(uri);
        assert_eq!(payload, serde_json::json!({"uri": uri, "progress": null}));
    }
}
