#[doc(hidden)]
pub mod series;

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
