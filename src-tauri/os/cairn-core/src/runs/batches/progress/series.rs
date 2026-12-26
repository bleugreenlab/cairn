use std::collections::BTreeMap;

use cairn_common::batch_progress::{ProgressFields, MAX_METRICS};
use serde::{Deserialize, Serialize};

pub const MAX_POINTS: usize = 120;
pub const MAX_SERIES_ITEMS: usize = 4;

// WHY: point i is always write number i * stride, and halving keeps the even
// indices, so the kept points depend only on the write count. Persisting
// `seq` and `stride` lets a resumed follower thin exactly as the dead one would.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricSeries {
    origin_unix_ms: u64,
    seq: u64,
    pub stride: u64,
    pub t: Vec<u64>,
    pub n: Vec<Option<u64>>,
    pub y: BTreeMap<String, Vec<Option<f64>>>,
    #[serde(default = "counted_until_shown_otherwise")]
    counted: bool,
    #[serde(default)]
    last_count: Option<u64>,
}

fn counted_until_shown_otherwise() -> bool {
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Axis {
    Step,
    Elapsed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeriesPoint {
    pub x: u64,
    pub values: BTreeMap<String, f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeriesView {
    pub axis: Axis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    pub decimated: bool,
    pub stride: u64,
    pub seq: u64,
    pub origin_unix_ms: u64,
    pub x: Vec<u64>,
    pub metrics: BTreeMap<String, Vec<Option<f64>>>,
    pub latest: SeriesPoint,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeriesDelta {
    pub seq: u64,
    pub stride: u64,
    pub axis: Axis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub point: Option<SeriesPoint>,
    pub latest: SeriesPoint,
}

impl MetricSeries {
    pub fn start(origin_unix_ms: u64) -> Self {
        Self {
            origin_unix_ms,
            seq: 0,
            stride: 1,
            t: Vec::new(),
            n: Vec::new(),
            y: BTreeMap::new(),
            counted: true,
            last_count: None,
        }
    }

    pub fn stamp(&self) -> (u64, u64) {
        (self.seq, self.stride)
    }

    pub fn points(&self) -> usize {
        self.t.len()
    }

    pub fn record(&mut self, fields: &ProgressFields, written_unix_ms: u64) -> bool {
        let write = self.seq;
        self.seq += 1;
        self.counted = self.counted
            && fields
                .current
                .is_some_and(|count| self.last_count.is_none_or(|last| count >= last));
        self.last_count = fields.current.or(self.last_count);
        if !write.is_multiple_of(self.stride) {
            return false;
        }
        let len = self.t.len();
        for key in fields.metrics.keys() {
            if !self.y.contains_key(key) && self.y.len() < MAX_METRICS {
                self.y.insert(key.clone(), vec![None; len]);
            }
        }
        let t = self.seconds(written_unix_ms);
        self.t.push(t);
        self.n.push(fields.current);
        for (key, column) in &mut self.y {
            column.push(fields.metrics.get(key).copied());
        }
        if self.t.len() > MAX_POINTS {
            self.halve();
        }
        true
    }

    fn halve(&mut self) {
        fn keep_even<T>(column: &mut Vec<T>) {
            let mut index = 0;
            column.retain(|_| {
                index += 1;
                index % 2 == 1
            });
        }
        self.stride = self.stride.saturating_mul(2);
        keep_even(&mut self.t);
        keep_even(&mut self.n);
        self.y.values_mut().for_each(keep_even);
    }

    fn seconds(&self, written_unix_ms: u64) -> u64 {
        let since = written_unix_ms.saturating_sub(self.origin_unix_ms) / 1000;
        since.max(self.t.last().copied().unwrap_or(0))
    }

    // WHY: one axis holds for the whole series, judged over every write rather
    // than the kept points: a count that reset or went missing on a write the
    // stride skipped, or on a point a later thinning dropped, still rules the
    // count out as the x of every point.
    pub fn axis(&self) -> Axis {
        if self.counted {
            Axis::Step
        } else {
            Axis::Elapsed
        }
    }

    fn x(&self, axis: Axis, index: usize) -> u64 {
        match axis {
            Axis::Step => self.n[index].unwrap_or(0),
            Axis::Elapsed => self.t[index],
        }
    }

    fn point(&self, axis: Axis, index: usize) -> SeriesPoint {
        SeriesPoint {
            x: self.x(axis, index),
            values: self
                .y
                .iter()
                .filter_map(|(key, column)| Some((key.clone(), column[index]?)))
                .collect(),
        }
    }

    fn latest(&self, axis: Axis, fields: &ProgressFields, written_unix_ms: u64) -> SeriesPoint {
        let last = self
            .points()
            .checked_sub(1)
            .map(|index| self.x(axis, index));
        let x = match axis {
            Axis::Step => fields.current.or(last).unwrap_or(0),
            Axis::Elapsed => self.seconds(written_unix_ms),
        };
        SeriesPoint {
            x,
            values: fields.metrics.clone(),
        }
    }

    pub fn view(&self, latest: &ProgressFields, latest_written_unix_ms: u64) -> SeriesView {
        let axis = self.axis();
        SeriesView {
            axis,
            unit: latest.unit.clone().filter(|_| axis == Axis::Step),
            decimated: self.stride > 1,
            stride: self.stride,
            seq: self.seq,
            origin_unix_ms: self.origin_unix_ms,
            x: (0..self.points())
                .map(|index| self.x(axis, index))
                .collect(),
            metrics: self.y.clone(),
            latest: self.latest(axis, latest, latest_written_unix_ms),
        }
    }

    pub fn delta(
        &self,
        accepted: bool,
        latest: &ProgressFields,
        latest_written_unix_ms: u64,
    ) -> SeriesDelta {
        let axis = self.axis();
        SeriesDelta {
            seq: self.seq,
            stride: self.stride,
            axis,
            unit: latest.unit.clone().filter(|_| axis == Axis::Step),
            point: accepted
                .then(|| self.points().checked_sub(1))
                .flatten()
                .map(|index| self.point(axis, index)),
            latest: self.latest(axis, latest, latest_written_unix_ms),
        }
    }
}
