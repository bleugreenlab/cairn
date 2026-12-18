use serde::{Deserialize, Serialize};

use super::vibes::{AxisSet, VibeAxis};

pub const PHASE: &str = "phase";
pub const FRICTION: &str = "friction";

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunPosition {
    pub run_progress: f64,
    pub dist_prev_error: Option<i64>,
    pub dist_next_error: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Positive,
    Negative,
}

impl RunPosition {
    pub fn phase(&self) -> Option<Side> {
        if self.run_progress > 0.85 {
            Some(Side::Positive)
        } else if self.run_progress < 0.15 {
            Some(Side::Negative)
        } else {
            None
        }
    }

    pub fn friction(&self) -> Option<Side> {
        match self.dist_prev_error {
            Some(distance) if distance <= 2 => Some(Side::Positive),
            Some(distance) if distance >= 15 => Some(Side::Negative),
            Some(_) => None,
            None => Some(Side::Negative),
        }
    }
}

pub fn run_positions(errors: &[bool]) -> Vec<RunPosition> {
    let n = errors.len();
    let progress = |i: usize| {
        if n > 1 {
            i as f64 / (n - 1) as f64
        } else {
            0.0
        }
    };
    let mut prev = vec![None; n];
    let mut last: Option<usize> = None;
    for (i, is_error) in errors.iter().enumerate() {
        prev[i] = last.map(|at| (i - at) as i64);
        if *is_error {
            last = Some(i);
        }
    }
    let mut next = vec![None; n];
    let mut following: Option<usize> = None;
    for i in (0..n).rev() {
        next[i] = following.map(|at| (at - i) as i64);
        if errors[i] {
            following = Some(i);
        }
    }
    (0..n)
        .map(|i| RunPosition {
            run_progress: progress(i),
            dist_prev_error: prev[i],
            dist_next_error: next[i],
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    pub vector: Vec<f32>,
    pub position: RunPosition,
    pub in_distribution: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassCounts {
    pub phase_positive: u64,
    pub phase_negative: u64,
    pub friction_positive: u64,
    pub friction_negative: u64,
    pub distribution: u64,
}

impl ClassCounts {
    pub fn of<'a>(samples: impl IntoIterator<Item = (&'a RunPosition, bool)>) -> Self {
        let mut counts = Self::default();
        for (position, in_distribution) in samples {
            counts.add(position, in_distribution);
        }
        counts
    }

    pub fn add(&mut self, position: &RunPosition, in_distribution: bool) {
        match position.phase() {
            Some(Side::Positive) => self.phase_positive += 1,
            Some(Side::Negative) => self.phase_negative += 1,
            None => {}
        }
        match position.friction() {
            Some(Side::Positive) => self.friction_positive += 1,
            Some(Side::Negative) => self.friction_negative += 1,
            None => {}
        }
        if in_distribution {
            self.distribution += 1;
        }
    }

    pub fn enough(&self, min: u64) -> bool {
        [
            self.phase_positive,
            self.phase_negative,
            self.friction_positive,
            self.friction_negative,
            self.distribution,
        ]
        .iter()
        .all(|count| *count >= min)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum AxesError {
    TooFew { counts: ClassCounts, needed: u64 },
    MixedWidths,
}

impl std::fmt::Display for AxesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooFew { counts, needed } => write!(
                f,
                "not enough labelled history: phase {}/{}, friction {}/{}, distribution {} (each needs {needed})",
                counts.phase_positive,
                counts.phase_negative,
                counts.friction_positive,
                counts.friction_negative,
                counts.distribution
            ),
            Self::MixedWidths => f.write_str("the samples are not all one width"),
        }
    }
}

pub fn compute_axes(
    model: &str,
    samples: &[Sample],
    min_per_class: u64,
) -> Result<AxisSet, AxesError> {
    let counts = ClassCounts::of(
        samples
            .iter()
            .map(|sample| (&sample.position, sample.in_distribution)),
    );
    if !counts.enough(min_per_class) {
        return Err(AxesError::TooFew {
            counts,
            needed: min_per_class,
        });
    }
    let dims = samples[0].vector.len();
    if samples.iter().any(|sample| sample.vector.len() != dims) {
        return Err(AxesError::MixedWidths);
    }

    let units: Vec<Vec<f32>> = samples.iter().map(|sample| unit(&sample.vector)).collect();
    let classes = |side: fn(&RunPosition) -> Option<Side>| {
        let mut positive = Vec::new();
        let mut negative = Vec::new();
        for (sample, vector) in samples.iter().zip(&units) {
            match side(&sample.position) {
                Some(Side::Positive) => positive.push(vector.clone()),
                Some(Side::Negative) => negative.push(vector.clone()),
                None => {}
            }
        }
        contrast_axis(&positive, &negative)
    };
    let population: Vec<&Vec<f32>> = samples
        .iter()
        .zip(&units)
        .filter(|(sample, _)| sample.in_distribution)
        .map(|(_, vector)| vector)
        .collect();

    let axes = [
        (PHASE, classes(RunPosition::phase)),
        (FRICTION, classes(RunPosition::friction)),
    ]
    .into_iter()
    .map(|(name, vector)| {
        let mut projections: Vec<f32> = population.iter().map(|v| dot(v, &vector)).collect();
        projections.sort_by(f32::total_cmp);
        VibeAxis {
            name: name.to_string(),
            percentiles: percentile_table(&projections),
            vector,
        }
    })
    .collect();

    Ok(AxisSet {
        model: model.to_string(),
        dims: dims as u32,
        axes,
    })
}

pub fn axis_agreement(a: &AxisSet, b: &AxisSet) -> [Option<f32>; 2] {
    [PHASE, FRICTION].map(|name| {
        let (x, y) = (a.axis(name)?, b.axis(name)?);
        (x.vector.len() == y.vector.len()).then(|| dot(&unit(&x.vector), &unit(&y.vector)))
    })
}

fn unit(v: &[f32]) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm == 0.0 {
        v.to_vec()
    } else {
        v.iter().map(|x| x / norm).collect()
    }
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn mean(vectors: &[Vec<f32>]) -> Vec<f32> {
    let Some(first) = vectors.first() else {
        return Vec::new();
    };
    let mut sum = vec![0.0_f32; first.len()];
    for vector in vectors {
        for (total, value) in sum.iter_mut().zip(vector) {
            *total += value;
        }
    }
    let n = vectors.len() as f32;
    sum.iter().map(|total| total / n).collect()
}

fn contrast_axis(positive: &[Vec<f32>], negative: &[Vec<f32>]) -> Vec<f32> {
    let difference: Vec<f32> = mean(positive)
        .iter()
        .zip(mean(negative))
        .map(|(p, n)| p - n)
        .collect();
    unit(&difference)
}

fn percentile_table(sorted: &[f32]) -> Vec<f32> {
    (0..=100)
        .map(|p| percentile(sorted, p as f32 / 100.0))
        .collect()
}

fn percentile(sorted: &[f32], q: f32) -> f32 {
    match sorted.len() {
        0 => 0.0,
        1 => sorted[0],
        n => {
            let rank = q * (n - 1) as f32;
            let lo = rank.floor() as usize;
            let hi = (lo + 1).min(n - 1);
            sorted[lo] + (rank - lo as f32) * (sorted[hi] - sorted[lo])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::embeddings::VectorKey;
    use crate::embeddings::VibeState;

    fn at(run_progress: f64, dist_prev_error: Option<i64>) -> RunPosition {
        RunPosition {
            run_progress,
            dist_prev_error,
            dist_next_error: None,
        }
    }

    fn fixed_samples(per_class: usize) -> Vec<Sample> {
        let mut samples = Vec::new();
        for i in 0..per_class {
            let jitter = i as f32 * 0.01;
            for (vector, position) in [
                (vec![1.0, jitter, 1.0], at(0.95, Some(40))),
                (vec![-1.0, -jitter, 1.0], at(0.05, Some(40))),
                (vec![jitter, 1.0, 1.0], at(0.5, Some(1))),
                (vec![-jitter, -1.0, 1.0], at(0.5, None)),
            ] {
                samples.push(Sample {
                    vector,
                    position,
                    in_distribution: true,
                });
            }
        }
        samples
    }

    #[test]
    fn axes_are_learned_from_fixed_vectors() {
        let set = compute_axes("m", &fixed_samples(10), 5).unwrap();
        assert_eq!((set.model.as_str(), set.dims), ("m", 3));
        let phase = set.axis(PHASE).unwrap();
        let friction = set.axis(FRICTION).unwrap();
        assert!(phase.vector[0] > 0.95, "{:?}", phase.vector);
        assert!(friction.vector[1] > 0.6, "{:?}", friction.vector);
        assert!(phase.vector[2].abs() < 1e-6, "the shared offset cancels");
        for axis in [phase, friction] {
            assert_eq!(axis.percentiles.len(), 101);
            assert!(axis.percentiles.windows(2).all(|w| w[0] <= w[1]));
        }

        let state = VibeState::empty();
        state.insert(set);
        let key = VectorKey {
            model: "m".into(),
            dims: Some(3),
        };
        let ship = state.assign_one("a", &key, &[1.0, 0.0, 1.0]).unwrap();
        let explore = state.assign_one("b", &key, &[-1.0, 0.0, 1.0]).unwrap();
        assert!(
            ship.phase > 0.6 && explore.phase < 0.4,
            "{ship:?} {explore:?}"
        );
    }

    #[test]
    fn too_few_in_any_class_is_refused_with_the_counts() {
        let mut samples = fixed_samples(10);
        let mut kept = 0;
        samples.retain(|sample| {
            if sample.position.friction() == Some(Side::Positive) {
                kept += 1;
                kept <= 2
            } else {
                true
            }
        });
        match compute_axes("m", &samples, 5) {
            Err(AxesError::TooFew { counts, needed }) => {
                assert_eq!(needed, 5);
                assert_eq!(counts.friction_positive, 2);
                assert_eq!(counts.phase_positive, 10);
            }
            other => panic!("expected a refusal, got {other:?}"),
        }

        let mut few_drawn = fixed_samples(10);
        for sample in few_drawn.iter_mut().skip(3) {
            sample.in_distribution = false;
        }
        assert!(matches!(
            compute_axes("m", &few_drawn, 5),
            Err(AxesError::TooFew { counts, .. }) if counts.distribution == 3
        ));
        assert!(matches!(
            compute_axes("m", &[], 1),
            Err(AxesError::TooFew { .. })
        ));
    }

    #[test]
    fn mixed_widths_are_refused() {
        let mut samples = fixed_samples(3);
        samples[0].vector.push(0.0);
        assert_eq!(compute_axes("m", &samples, 1), Err(AxesError::MixedWidths));
    }

    #[test]
    fn agreement_is_the_cosine_per_axis() {
        let set = compute_axes("m", &fixed_samples(10), 5).unwrap();
        let [phase, friction] = axis_agreement(&set, &set);
        assert!((phase.unwrap() - 1.0).abs() < 1e-5);
        assert!((friction.unwrap() - 1.0).abs() < 1e-5);
        let bundled = AxisSet::bundled().unwrap();
        assert_eq!(
            axis_agreement(&set, &bundled),
            [None, None],
            "widths differ"
        );
    }
}
