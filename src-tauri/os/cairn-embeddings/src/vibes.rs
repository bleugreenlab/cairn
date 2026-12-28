use std::sync::RwLock;

use serde::{Deserialize, Serialize};

use super::vector::cosine_similarity;

const H_EXPLORE: f32 = 265.0;
const H_SHIP: f32 = 150.0;
const H_FRICTION: f32 = 28.0;
const W_HUE: f32 = 0.85;
const C_CALM: f32 = 0.06;
const C_HOT: f32 = 0.21;
const L_CALM: f32 = 0.72;
const L_HOT: f32 = 0.62;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VibeAxis {
    pub name: String,
    pub vector: Vec<f32>,
    pub percentiles: Vec<f32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AxisSet {
    pub model: String,
    pub dims: u32,
    pub axes: Vec<VibeAxis>,
}

impl AxisSet {
    pub fn bundled() -> Option<Self> {
        serde_json::from_str(BUNDLED_AXES)
            .map_err(|e| log::error!("Failed to parse bundled vibe axes: {e}"))
            .ok()
    }

    pub fn axis(&self, name: &str) -> Option<&VibeAxis> {
        self.axes.iter().find(|a| a.name == name)
    }

    pub fn covers(&self, model: &str, dims: Option<u32>) -> bool {
        self.model == model && dims.is_none_or(|dims| dims == self.dims)
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VibeAssignment {
    event_id: String,
    pub(crate) css_color: String,
    pub(crate) phase: f32,
    pub(crate) friction: f32,
}

pub struct VibeState {
    sets: RwLock<Vec<AxisSet>>,
}

pub(crate) fn axis_key(provider: &str, model: &str, dims: Option<u32>) -> String {
    let width = dims.map_or_else(|| "native".to_string(), |width| width.to_string());
    format!("axis:v1:{}:{provider}:{model}:{width}", provider.len())
}

const BUNDLED_AXES: &str = include_str!("vibe_axes.json");

impl VibeState {
    pub fn empty() -> Self {
        Self {
            sets: RwLock::new(Vec::new()),
        }
    }

    pub fn from_bundled() -> Self {
        let state = Self::empty();
        if let Some(mut bundle) = AxisSet::bundled() {
            log::info!(
                "VibeState loaded {} contrast axes for {} at {}",
                bundle.axes.len(),
                bundle.model,
                bundle.dims
            );
            bundle.model = axis_key(
                cairn_models::types::embedding::CAIRN_GATEWAY_KEY,
                &bundle.model,
                Some(bundle.dims),
            );
            state.insert(bundle);
        }
        state
    }

    pub fn insert(&self, set: AxisSet) {
        let mut sets = self.sets.write().unwrap_or_else(|e| e.into_inner());
        sets.retain(|held| !(held.model == set.model && held.dims == set.dims));
        sets.push(set);
    }

    pub fn covers(&self, model: &str, dims: Option<u32>) -> bool {
        self.sets
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|set| set.covers(model, dims))
    }

    pub(crate) fn assign_one(
        &self,
        event_id: &str,
        key: &super::VectorKey,
        embedding: &[f32],
    ) -> Option<VibeAssignment> {
        let sets = self.sets.read().unwrap_or_else(|e| e.into_inner());
        let set = sets.iter().find(|set| {
            key.model == set.model
                && key.dims == Some(set.dims)
                && embedding.len() == set.dims as usize
        })?;
        let phase_axis = set.axis("phase")?;
        let friction_axis = set.axis("friction")?;

        let phase = percentile_rank(
            cosine_similarity(embedding, &phase_axis.vector),
            &phase_axis.percentiles,
        );
        let friction = percentile_rank(
            cosine_similarity(embedding, &friction_axis.vector),
            &friction_axis.percentiles,
        );

        Some(VibeAssignment {
            event_id: event_id.to_string(),
            css_color: color_for(phase, friction),
            phase,
            friction,
        })
    }
}

fn percentile_rank(x: f32, breaks: &[f32]) -> f32 {
    if breaks.len() < 2 {
        return 0.0;
    }
    let last = breaks.len() - 1;
    if x <= breaks[0] {
        return 0.0;
    }
    if x >= breaks[last] {
        return 1.0;
    }
    let i = breaks.partition_point(|&b| b < x);
    let b0 = breaks[i - 1];
    let b1 = breaks[i];
    let frac = if (b1 - b0).abs() < f32::EPSILON {
        0.0
    } else {
        (x - b0) / (b1 - b0)
    };
    ((i - 1) as f32 + frac) / last as f32
}

fn color_components(phase01: f32, friction01: f32) -> (f32, f32, f32) {
    let phase01 = phase01.clamp(0.0, 1.0);
    let friction01 = friction01.clamp(0.0, 1.0);
    let hue_phase = H_EXPLORE + (H_SHIP - H_EXPLORE) * phase01;
    let hue = shortarc_lerp(hue_phase, H_FRICTION, W_HUE * friction01);
    let chroma = C_CALM + (C_HOT - C_CALM) * friction01;
    let light = L_CALM + (L_HOT - L_CALM) * friction01;
    (light, chroma, hue)
}

fn color_for(phase01: f32, friction01: f32) -> String {
    let (light, chroma, hue) = color_components(phase01, friction01);
    format!("oklch({:.2} {:.3} {:.0})", light, chroma, hue)
}

pub fn parse_css_color(css_color: &str) -> Option<(f64, f64, f64)> {
    let css_color = css_color.trim().to_ascii_lowercase();
    let mut parts = css_color
        .strip_prefix("oklch(")?
        .strip_suffix(')')?
        .split_whitespace();
    let (light, chroma, hue) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let number = |text: &str| text.parse::<f64>().ok().filter(|value| value.is_finite());
    let light = match light.strip_suffix('%') {
        Some(percent) => number(percent)? / 100.0,
        None => number(light)?,
    };
    let chroma = number(chroma)?;
    let hue = number(hue.strip_suffix("deg").unwrap_or(hue))?;
    (light >= 0.0 && chroma >= 0.0).then_some((light, chroma, hue))
}

fn shortarc_lerp(a: f32, b: f32, t: f32) -> f32 {
    let delta = ((b - a + 540.0) % 360.0) - 180.0;
    (a + delta * t).rem_euclid(360.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ramp(lo: f32, hi: f32) -> Vec<f32> {
        (0..=100)
            .map(|i| lo + (hi - lo) * (i as f32 / 100.0))
            .collect()
    }

    #[test]
    fn percentile_rank_clamps_below_and_above() {
        let b = ramp(-1.0, 1.0);
        assert_eq!(percentile_rank(-5.0, &b), 0.0);
        assert_eq!(percentile_rank(-1.0, &b), 0.0);
        assert_eq!(percentile_rank(5.0, &b), 1.0);
        assert_eq!(percentile_rank(1.0, &b), 1.0);
    }

    #[test]
    fn percentile_rank_degenerate_table() {
        assert_eq!(percentile_rank(0.5, &[]), 0.0);
        assert_eq!(percentile_rank(0.5, &[0.1]), 0.0);
    }

    #[test]
    fn color_for_formats_oklch() {
        let s = color_for(0.0, 0.0);
        assert_eq!(
            s,
            format!("oklch({:.2} {:.3} {:.0})", L_CALM, C_CALM, H_EXPLORE)
        );
    }

    #[test]
    fn every_assigned_color_parses_back_to_its_components() {
        for phase in [0.0, 0.3, 1.0] {
            for friction in [0.0, 0.5, 1.0] {
                let (light, chroma, hue) = color_components(phase, friction);
                let parsed = parse_css_color(&color_for(phase, friction)).unwrap();
                assert!((parsed.0 - f64::from(light)).abs() <= 0.006);
                assert!((parsed.1 - f64::from(chroma)).abs() <= 0.0006);
                assert!((parsed.2 - f64::from(hue)).abs() <= 0.51);
            }
        }
        assert_eq!(
            parse_css_color(" OKLCH( 72% 0.06 -95deg ) "),
            Some((0.72, 0.06, -95.0))
        );
        for refused in [
            "",
            "red",
            "oklch(0.7 0.1)",
            "oklch(0.7 0.1 30 / 1)",
            "oklch(a b c)",
        ] {
            assert_eq!(parse_css_color(refused), None, "{refused}");
        }
    }

    fn synthetic(axes: Vec<VibeAxis>) -> VibeState {
        let state = VibeState::empty();
        state.insert(AxisSet {
            model: "m".into(),
            dims: 2,
            axes,
        });
        state
    }

    fn key(model: &str, dims: u32) -> crate::VectorKey {
        crate::VectorKey {
            model: model.into(),
            dims: Some(dims),
        }
    }

    #[test]
    fn assign_one_none_without_axes() {
        let state = synthetic(Vec::new());
        assert!(state.assign_one("evt", &key("m", 2), &[1.0, 0.0]).is_none());
    }

    #[test]
    fn assign_one_none_with_only_one_axis() {
        let state = synthetic(vec![VibeAxis {
            name: "phase".into(),
            vector: vec![1.0, 0.0],
            percentiles: ramp(-1.0, 1.0),
        }]);
        assert!(state.assign_one("evt", &key("m", 2), &[1.0, 0.0]).is_none());
    }

    #[test]
    fn only_a_vector_of_the_bundles_space_is_coloured() {
        let state = VibeState::from_bundled();
        let vector = vec![0.01; 1536];
        assert!(state
            .assign_one(
                "evt",
                &key(&axis_key("cairn", "cohere-embed-v4", Some(1536)), 1536),
                &vector
            )
            .is_some());
        assert!(state
            .assign_one("evt", &key("qwen/qwen3-embedding-4b", 1536), &vector)
            .is_none());
        assert!(state
            .assign_one("evt", &key("cohere-embed-v4", 256), &vector[..256])
            .is_none());
    }

    #[test]
    fn each_space_is_coloured_by_its_own_set() {
        let state = VibeState::from_bundled();
        let qwen = |phase: Vec<f32>| AxisSet {
            model: "qwen".into(),
            dims: 2,
            axes: vec![
                VibeAxis {
                    name: "phase".into(),
                    vector: phase,
                    percentiles: ramp(-1.0, 1.0),
                },
                VibeAxis {
                    name: "friction".into(),
                    vector: vec![0.0, 1.0],
                    percentiles: ramp(-1.0, 1.0),
                },
            ],
        };
        assert!(!state.covers("qwen", Some(2)));
        state.insert(qwen(vec![1.0, 0.0]));
        assert!(state.covers("qwen", Some(2)));
        assert!(
            state.covers("qwen", None),
            "an unknown width matches the model"
        );
        assert!(!state.covers("qwen", Some(3)));
        assert!(
            state.covers(
                &axis_key("cairn", "cohere-embed-v4", Some(1536)),
                Some(1536)
            ),
            "the bundled set stays"
        );
        let ship = state.assign_one("e", &key("qwen", 2), &[1.0, 0.0]).unwrap();
        assert!((ship.phase - 1.0).abs() < 1e-3);

        state.insert(qwen(vec![-1.0, 0.0]));
        let flipped = state.assign_one("e", &key("qwen", 2), &[1.0, 0.0]).unwrap();
        assert!(flipped.phase < 1e-3);
    }

    #[test]
    fn assign_one_orders_phase_and_friction() {
        let state = synthetic(vec![
            VibeAxis {
                name: "phase".into(),
                vector: vec![1.0, 0.0],
                percentiles: ramp(-1.0, 1.0),
            },
            VibeAxis {
                name: "friction".into(),
                vector: vec![0.0, 1.0],
                percentiles: ramp(-1.0, 1.0),
            },
        ]);
        let space = key("m", 2);

        let ship = state.assign_one("ship", &space, &[1.0, 0.0]).unwrap();
        let explore = state.assign_one("explore", &space, &[-1.0, 0.0]).unwrap();
        assert!(ship.phase > explore.phase);
        assert!((ship.phase - 1.0).abs() < 1e-3);
        assert!(explore.phase < 1e-3);
        assert!((ship.friction - 0.5).abs() < 1e-2);

        let stuck = state.assign_one("stuck", &space, &[0.0, 1.0]).unwrap();
        let smooth = state.assign_one("smooth", &space, &[0.0, -1.0]).unwrap();
        assert!(stuck.friction > smooth.friction);
        assert!((stuck.friction - 1.0).abs() < 1e-3);
        assert!(smooth.friction < 1e-3);

        let (_, c_stuck, _) = color_components(stuck.phase, stuck.friction);
        let (_, c_smooth, _) = color_components(smooth.phase, smooth.friction);
        assert!(c_stuck > c_smooth);
    }
}
