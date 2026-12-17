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
    stride: u64,
    t: Vec<u64>,
    n: Vec<Option<u64>>,
    y: BTreeMap<String, Vec<Option<f64>>>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::batch_progress::round_significant;

    fn fields(current: Option<u64>, metrics: &[(&str, f64)]) -> ProgressFields {
        ProgressFields {
            current,
            unit: Some("mb".into()),
            metrics: metrics
                .iter()
                .map(|(key, value)| ((*key).to_owned(), *value))
                .collect(),
            ..Default::default()
        }
    }

    fn run(writes: u64) -> MetricSeries {
        let mut series = MetricSeries::start(1_000_000);
        for write in 0..writes {
            series.record(
                &fields(Some(write), &[("loss", 1.0 / (write + 1) as f64)]),
                1_000_000 + write * 5_000,
            );
        }
        series
    }

    #[test]
    fn a_long_run_stays_bounded_keeps_its_first_write_and_thins_deterministically() {
        let series = run(3_000);
        assert!(series.points() <= MAX_POINTS, "{}", series.points());
        assert!(series.points() > MAX_POINTS / 2, "{}", series.points());
        assert_eq!(series.n[0], Some(0));
        assert_eq!(series.y["loss"][0], Some(1.0));
        assert_eq!(series.stride, 32);
        assert!(series
            .n
            .iter()
            .enumerate()
            .all(|(index, n)| *n == Some(index as u64 * series.stride)));
        assert_eq!(
            serde_json::to_string(&series).unwrap(),
            serde_json::to_string(&run(3_000)).unwrap()
        );
        let view = series.view(&fields(Some(2_999), &[("loss", 0.1)]), 1_000_000);
        assert!(view.decimated);
        assert_eq!(view.latest.x, 2_999);
    }

    #[test]
    fn a_count_that_resets_puts_the_series_on_elapsed_time() {
        let monotonic = run(10);
        let view = monotonic.view(&fields(Some(9), &[("loss", 0.1)]), 1_045_000);
        assert_eq!(view.axis, Axis::Step);
        assert_eq!(view.unit.as_deref(), Some("mb"));
        assert_eq!(view.x, (0..10).collect::<Vec<_>>());

        let mut epochs = MetricSeries::start(0);
        for (write, current) in [10, 20, 30, 5, 15].into_iter().enumerate() {
            epochs.record(
                &fields(Some(current), &[("loss", 1.0)]),
                write as u64 * 40_000,
            );
        }
        let view = epochs.view(&fields(Some(25), &[("loss", 1.0)]), 200_500);
        assert_eq!(view.axis, Axis::Elapsed);
        assert_eq!(view.unit, None);
        assert_eq!(view.x, [0, 40, 80, 120, 160]);
        assert_eq!(view.latest.x, 200);

        let mut uncounted = MetricSeries::start(0);
        uncounted.record(&fields(None, &[("loss", 1.0)]), 0);
        assert_eq!(uncounted.axis(), Axis::Elapsed);
    }

    #[test]
    fn a_reset_on_a_skipped_or_thinned_write_still_puts_the_series_on_time() {
        let mut skipped = run(130);
        assert_eq!((skipped.stride, skipped.axis()), (2, Axis::Step));
        assert!(skipped.record(&fields(Some(130), &[("loss", 1.0)]), 2_000_000));
        assert!(!skipped.record(&fields(Some(1), &[("loss", 1.0)]), 2_005_000));
        assert_eq!(skipped.axis(), Axis::Elapsed);
        let restored: MetricSeries =
            serde_json::from_str(&serde_json::to_string(&skipped).unwrap()).unwrap();
        assert_eq!(
            restored.axis(),
            Axis::Elapsed,
            "a restart keeps the verdict"
        );

        let mut thinned = MetricSeries::start(0);
        for write in 0..=MAX_POINTS as u64 {
            let count = if write == 1 { 0 } else { write + 5 };
            thinned.record(&fields(Some(count), &[("loss", 1.0)]), write * 5_000);
        }
        assert_eq!(thinned.stride, 2);
        assert!(
            !thinned.n.contains(&Some(0)),
            "the reset point was thinned away"
        );
        assert_eq!(thinned.axis(), Axis::Elapsed);
    }

    #[test]
    fn a_delta_carries_the_unit_its_axis_shows() {
        let series = run(3);
        let mut latest = fields(Some(3), &[("loss", 0.5)]);
        assert_eq!(series.delta(false, &latest, 0).unit.as_deref(), Some("mb"));
        latest.unit = None;
        assert_eq!(series.delta(false, &latest, 0).unit, None);
    }

    #[test]
    fn a_key_first_seen_later_is_null_before_it_and_a_ninth_is_ignored() {
        let mut series = MetricSeries::start(0);
        series.record(&fields(Some(1), &[("loss", 1.0)]), 0);
        series.record(&fields(Some(2), &[("loss", 0.9)]), 5_000);
        series.record(
            &fields(Some(3), &[("loss", 0.8), ("val_auroc", 0.87)]),
            10_000,
        );
        series.record(&fields(Some(4), &[("loss", 0.7)]), 15_000);
        assert_eq!(series.y["val_auroc"], [None, None, Some(0.87), None]);

        let mut full = MetricSeries::start(0);
        let eight: Vec<(String, f64)> = (0..8).map(|k| (format!("k{k}"), 1.0)).collect();
        let eight: Vec<(&str, f64)> = eight.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        full.record(&fields(Some(1), &eight), 0);
        full.record(&fields(Some(2), &[("z", 1.0)]), 5_000);
        assert_eq!(full.y.len(), MAX_METRICS);
        assert!(!full.y.contains_key("z"));
    }

    #[test]
    fn time_never_runs_backwards_on_the_executors_clock() {
        let mut series = MetricSeries::start(100_000);
        series.record(&fields(Some(1), &[("loss", 1.0)]), 100_000);
        series.record(&fields(Some(2), &[("loss", 1.0)]), 160_000);
        series.record(&fields(Some(3), &[("loss", 1.0)]), 50_000);
        assert_eq!(series.t, [0, 60, 60]);
    }

    #[test]
    fn the_worst_case_series_of_one_item_stays_within_twelve_kib() {
        let mut series = MetricSeries::start(0);
        let keys: Vec<String> = (0..8).map(|k| format!("{k}{}", "k".repeat(31))).collect();
        for write in 0..MAX_POINTS as u64 {
            let metrics: Vec<(&str, f64)> = keys
                .iter()
                .enumerate()
                .map(|(k, key)| {
                    let raw = -0.123457 - (write * 8 + k as u64) as f64 * 1e-6;
                    (key.as_str(), round_significant(raw, 6))
                })
                .collect();
            series.record(&fields(Some(90_000_000 + write), &metrics), write * 800_000);
        }
        assert_eq!(series.points(), MAX_POINTS);
        let bytes = serde_json::to_string(&series).unwrap().len();
        assert!(bytes <= 12 * 1024, "{bytes} bytes");
    }
}
