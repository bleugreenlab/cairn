#[cfg(test)]
use crate::bloom::WeightedEdge;
use crate::bloom::{nonnegative, BloomError};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Rename {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Observations {
    pub plan_seeds: Option<Vec<String>>,
    pub issue_seeds: Option<Vec<String>>,
    pub false_alarm_pairs: Option<Vec<(String, String)>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryEvent {
    pub commit: String,

    pub timestamp: i64,

    pub touched: Vec<String>,
    pub renames: Vec<Rename>,

    #[serde(default)]
    pub observations: Observations,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayConfig {
    pub half_life_days: f64,
    pub alpha: f64,
    pub cochange_max_files: usize,
    #[cfg(test)]
    pub learned_max_files: usize,
    pub max_degree: usize,
    pub min_probability: f64,
    #[cfg(test)]
    pub min_learned_weight: f64,
    #[cfg(test)]
    pub decay: f64,
    #[cfg(test)]
    pub co_touch: f64,
    #[cfg(test)]
    pub omission: f64,
    #[cfg(test)]
    pub surprise: f64,
    #[cfg(test)]
    pub pruning: f64,
}

impl ReplayConfig {
    fn validate(&self) -> Result<(), BloomError> {
        if ![
            self.half_life_days,
            self.alpha,
            self.min_probability,
            #[cfg(test)]
            self.min_learned_weight,
            #[cfg(test)]
            self.decay,
            #[cfg(test)]
            self.co_touch,
            #[cfg(test)]
            self.omission,
            #[cfg(test)]
            self.surprise,
            #[cfg(test)]
            self.pruning,
        ]
        .into_iter()
        .all(nonnegative)
            || self.half_life_days <= 0.0
            || self.alpha <= 0.0
            || self.min_probability > 1.0
        {
            return Err(BloomError("invalid replay parameters".into()));
        }
        #[cfg(test)]
        if self.decay >= 1.0 || self.pruning > 1.0 {
            return Err(BloomError("invalid replay parameters".into()));
        }
        Ok(())
    }
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            half_life_days: 90.0,
            alpha: 1.5,
            cochange_max_files: 50,
            #[cfg(test)]
            learned_max_files: 50,
            max_degree: 60,
            min_probability: 0.01,
            #[cfg(test)]
            min_learned_weight: 0.005,
            #[cfg(test)]
            decay: 0.0015,
            #[cfg(test)]
            co_touch: 0.35,
            #[cfg(test)]
            omission: 1.6,
            #[cfg(test)]
            surprise: 0.7,
            #[cfg(test)]
            pruning: 0.05,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ObservationCoverage {
    pub events: usize,
    pub plan: usize,
    pub issue: usize,
    pub false_alarms: usize,
}

impl ObservationCoverage {
    pub fn reduced(&self) -> bool {
        self.events == 0
            || [self.plan, self.issue, self.false_alarms]
                .iter()
                .any(|&n| n < self.events)
    }
}

type Rows = BTreeMap<String, BTreeMap<String, f64>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "PersistedReplay")]
pub struct Replay {
    pub cutoff: i64,
    pub since_days: u32,
    pub causal_tip: Option<String>,
    #[serde(skip_serializing)]
    pub coverage: ObservationCoverage,
    config: ReplayConfig,
    commits: BTreeSet<String>,

    window: Vec<HistoryEvent>,

    withheld: Vec<HistoryEvent>,
    #[serde(skip_serializing)]
    weights: Weights,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedReplay {
    cutoff: i64,
    since_days: u32,
    causal_tip: Option<String>,
    config: ReplayConfig,
    commits: BTreeSet<String>,
    window: Vec<HistoryEvent>,
    withheld: Vec<HistoryEvent>,
}

impl TryFrom<PersistedReplay> for Replay {
    type Error = BloomError;

    fn try_from(input: PersistedReplay) -> Result<Self, BloomError> {
        let invalid = |what: &str| BloomError(format!("invalid persisted replay: {what}"));
        let mut state = Replay::empty(input.cutoff, input.since_days, &input.config)?;
        let start = state.window_start(input.cutoff);
        if input.commits.contains("")
            || match &input.causal_tip {
                Some(tip) => !input.commits.contains(tip),
                None => !input.commits.is_empty(),
            }
        {
            return Err(invalid("commit identities"));
        }
        let mut ids = BTreeSet::new();
        for e in &input.window {
            if e.timestamp >= input.cutoff
                || !input.commits.contains(&e.commit)
                || !ids.insert(&e.commit)
            {
                return Err(invalid("window event"));
            }
            e.validate(start)?;
        }
        if input
            .withheld
            .first()
            .is_some_and(|e| e.timestamp < input.cutoff)
        {
            return Err(invalid("withheld event precedes cutoff"));
        }
        let len = input.window.len();
        for e in input.window {
            state.absorb(e, start);
        }
        if state.window.len() != len {
            return Err(invalid("event outside the window"));
        }
        state.causal_tip = input.causal_tip;
        state.commits = input.commits;
        state.withheld = input.withheld;
        Ok(state)
    }
}

#[derive(Debug, Clone)]
#[cfg_attr(not(test), derive(Default))]
struct Weights {
    anchor: Option<i64>,
    counts: BTreeMap<String, f64>,
    pairs: Rows,
    #[cfg(test)]
    learned: Rows,
    #[cfg(test)]
    inverse_scale: f64,
}

#[cfg(test)]
impl Default for Weights {
    fn default() -> Self {
        Self {
            anchor: None,
            counts: BTreeMap::new(),
            pairs: Rows::new(),
            #[cfg(test)]
            learned: Rows::new(),
            #[cfg(test)]
            inverse_scale: 1.0,
        }
    }
}

const MAX_ANCHORED_HALF_LIVES: f64 = 512.0;

fn decay_between(from: i64, to: i64, half_life_days: f64) -> f64 {
    let age = (i128::from(to) - i128::from(from)) as f64;
    (-age / 86400.0 / half_life_days).exp2()
}

fn mechanical(p: &str) -> bool {
    let lower = p.to_ascii_lowercase();
    [
        ".snap", ".lock", ".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg", ".ico", ".woff",
        ".woff2", ".ttf", ".wasm",
    ]
    .iter()
    .any(|s| lower.ends_with(s))
        || matches!(
            p,
            "package-lock.json" | "infra/aws/package-lock.json" | "THIRD_PARTY_NOTICES.md"
        )
        || p.starts_with("changelog/")
        || p.contains("/__snapshots__/")
        || p.ends_with("third-party-notices.json")
}

fn add(rows: &mut Rows, from: &str, to: &str, value: f64) {
    if value > 0.0 && from != to {
        *rows
            .entry(from.to_owned())
            .or_default()
            .entry(to.to_owned())
            .or_default() += value;
    }
}

fn rename(rows: &mut Rows, r: &Rename) {
    if let Some(row) = rows.remove(&r.from) {
        for (v, w) in row {
            add(rows, &r.to, &v, w);
        }
    }
    for (u, row) in rows {
        if let Some(w) = row.remove(&r.from) {
            if u != &r.to {
                *row.entry(r.to.clone()).or_default() += w;
            }
        }
    }
}

#[cfg(test)]
fn reinforce(rows: &mut Rows, touched: &BTreeSet<&str>, seeds: Option<&[String]>, rate: f64) {
    let Some(seeds) = seeds else { return };
    let seeds: BTreeSet<_> = seeds.iter().map(String::as_str).collect();
    let missed: Vec<_> = touched.difference(&seeds).copied().collect();
    if !seeds.is_empty() && !missed.is_empty() {
        let weight = rate / ((seeds.len() as f64) * (missed.len() as f64)).sqrt();
        for u in seeds {
            for v in &missed {
                add(rows, u, v, weight);
            }
        }
    }
}

pub fn replay(
    events: &[HistoryEvent],
    cutoff: i64,
    since_days: u32,
    cfg: &ReplayConfig,
) -> Result<Replay, BloomError> {
    let mut state = Replay::empty(cutoff, since_days, cfg)?;
    state.advance(events, cutoff)?;
    Ok(state)
}

impl HistoryEvent {
    fn validate(&self, window_start: i64) -> Result<(), BloomError> {
        let mut from = BTreeSet::new();
        let mut to = BTreeSet::new();
        for r in &self.renames {
            if r.from.is_empty()
                || r.to.is_empty()
                || r.from == r.to
                || !from.insert(&r.from)
                || !to.insert(&r.to)
            {
                return Err(BloomError("invalid or conflicting rename".into()));
            }
        }

        if !from.is_disjoint(&to) {
            return Err(BloomError("overlapping rename pairs".into()));
        }
        if self.timestamp >= window_start && self.touched.iter().any(String::is_empty) {
            return Err(BloomError("empty touched path".into()));
        }
        Ok(())
    }
}

impl Weights {
    fn rename(&mut self, renames: &[Rename]) {
        for r in renames {
            if let Some(w) = self.counts.remove(&r.from) {
                *self.counts.entry(r.to.clone()).or_default() += w;
            }
            rename(&mut self.pairs, r);
            #[cfg(test)]
            rename(&mut self.learned, r);
        }
    }

    fn observe(&mut self, event: &HistoryEvent, anchor: i64, cfg: &ReplayConfig) {
        let anchor = *self.anchor.get_or_insert(anchor);
        let mut touched: BTreeSet<_> = event.touched.iter().map(String::as_str).collect();
        for r in &event.renames {
            touched.remove(r.from.as_str());
            touched.insert(&r.to);
        }
        touched.retain(|p| !mechanical(p));
        let k = touched.len();
        if (2..=cfg.cochange_max_files).contains(&k) {
            let w = decay_between(event.timestamp, anchor, cfg.half_life_days);
            let pair_w = w / (1.0 + 0.15 * (k - 2) as f64);
            for &u in &touched {
                *self.counts.entry(u.into()).or_default() += w;
                for &v in &touched {
                    add(&mut self.pairs, u, v, pair_w);
                }
            }
        }
        #[cfg(test)]
        self.observe_learned(&event.observations, &touched, cfg);
    }

    #[cfg(test)]
    fn observe_learned(
        &mut self,
        obs: &Observations,
        touched: &BTreeSet<&str>,
        cfg: &ReplayConfig,
    ) {
        let k = touched.len();
        self.inverse_scale /= 1.0 - cfg.decay;
        if self.inverse_scale > 1e6 {
            self.learned.retain(|_, row| {
                row.retain(|_, w| {
                    *w /= self.inverse_scale;
                    *w >= 1e-4
                });
                !row.is_empty()
            });
            self.inverse_scale = 1.0;
        }
        if !(2..=cfg.learned_max_files).contains(&k) {
            return;
        }
        let learned = &mut self.learned;
        let scale = self.inverse_scale;
        let co = scale * cfg.co_touch / ((k - 1) as f64).sqrt();
        for &u in touched {
            for &v in touched {
                add(learned, u, v, co);
            }
        }
        reinforce(
            learned,
            touched,
            obs.plan_seeds.as_deref(),
            scale * cfg.omission,
        );
        reinforce(
            learned,
            touched,
            obs.issue_seeds.as_deref(),
            scale * cfg.surprise,
        );
        for (u, v) in obs.false_alarm_pairs.iter().flatten() {
            if !touched.contains(v.as_str()) {
                if let Some(w) = learned.get_mut(u).and_then(|row| row.get_mut(v)) {
                    *w *= 1.0 - cfg.pruning;
                }
            }
        }
    }
}

impl Replay {
    fn empty(cutoff: i64, since_days: u32, cfg: &ReplayConfig) -> Result<Self, BloomError> {
        cfg.validate()?;
        Ok(Self {
            cutoff,
            since_days,
            causal_tip: None,
            coverage: ObservationCoverage::default(),
            config: cfg.clone(),
            commits: BTreeSet::new(),
            window: Vec::new(),
            withheld: Vec::new(),
            weights: Weights::default(),
        })
    }

    fn window_start(&self, cutoff: i64) -> i64 {
        cutoff.saturating_sub(i64::from(self.since_days) * 86400)
    }

    fn anchored_to_window(&self) -> bool {
        f64::from(self.since_days) / self.config.half_life_days <= MAX_ANCHORED_HALF_LIVES
    }

    pub fn advance(
        &mut self,
        new_events: &[HistoryEvent],
        new_cutoff: i64,
    ) -> Result<(), BloomError> {
        if new_cutoff < self.cutoff {
            return Err(BloomError("replay cutoff cannot move backwards".into()));
        }
        let start = self.window_start(new_cutoff);
        let mut ids = BTreeSet::new();
        for e in self
            .withheld
            .iter()
            .chain(new_events)
            .take_while(|e| e.timestamp < new_cutoff)
        {
            if e.commit.is_empty() || self.commits.contains(&e.commit) || !ids.insert(&e.commit) {
                return Err(BloomError("empty or duplicate commit identity".into()));
            }
            e.validate(start)?;
        }
        let landed = ids.len();

        let old_start = self.window_start(self.cutoff);
        let expired = self
            .window
            .iter()
            .any(|e| (old_start..start).contains(&e.timestamp));
        let reanchored = new_cutoff != self.cutoff && !self.anchored_to_window();
        self.cutoff = new_cutoff;
        if expired || reanchored {
            self.weights = Weights::default();
            self.coverage = ObservationCoverage::default();
            for e in std::mem::take(&mut self.window) {
                self.absorb(e, start);
            }
        }
        self.withheld.extend_from_slice(new_events);
        let withheld = self.withheld.split_off(landed);
        for e in std::mem::replace(&mut self.withheld, withheld) {
            self.commits.insert(e.commit.clone());
            self.causal_tip = Some(e.commit.clone());
            self.absorb(e, start);
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn withheld(&self) -> &[HistoryEvent] {
        &self.withheld
    }

    fn absorb(&mut self, mut event: HistoryEvent, start: i64) {
        let observed = event.timestamp >= start;
        if !observed {
            if self.window.is_empty() || event.renames.is_empty() {
                return;
            }
            event.touched.clear();
            event.observations = Observations::default();
        }
        self.weights.rename(&event.renames);
        if observed {
            let obs = &event.observations;
            self.coverage.events += 1;
            self.coverage.plan += usize::from(obs.plan_seeds.is_some());
            self.coverage.issue += usize::from(obs.issue_seeds.is_some());
            self.coverage.false_alarms += usize::from(obs.false_alarm_pairs.is_some());
            let anchor = if self.anchored_to_window() {
                event.timestamp
            } else {
                self.cutoff
            };
            self.weights.observe(&event, anchor, &self.config);
        }
        self.window.push(event);
    }

    pub(crate) fn max_degree(&self) -> usize {
        self.config.max_degree
    }

    pub(crate) fn cochange_rows(&self) -> impl Iterator<Item = (&str, Vec<(&str, f64)>)> {
        let cfg = &self.config;
        let scale = self.weights.anchor.map_or(1.0, |anchor| {
            decay_between(anchor, self.cutoff, cfg.half_life_days)
        });
        self.weights.pairs.iter().map(move |(u, row)| {
            let denom = self.weights.counts[u] * scale + cfg.alpha;
            let mut row: Vec<_> = row.iter().map(|(v, w)| (v.as_str(), *w)).collect();
            row.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(b.0)));
            row.truncate(cfg.max_degree);
            row.retain_mut(|(_, w)| {
                *w *= scale;
                let keep = *w >= cfg.min_probability * denom;
                *w /= denom;
                keep
            });
            (u.as_str(), row)
        })
    }

    #[cfg(test)]
    fn learned_rows(&self) -> impl Iterator<Item = (&str, Vec<(&str, f64)>)> {
        let cfg = &self.config;
        self.weights.learned.iter().map(move |(u, row)| {
            let mut row: Vec<_> = row
                .iter()
                .filter_map(|(v, w)| {
                    let w = w / self.weights.inverse_scale;
                    (w >= cfg.min_learned_weight && w > 0.0).then(|| (v.as_str(), w.ln_1p()))
                })
                .collect();
            row.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| b.0.cmp(a.0)));
            (u.as_str(), row)
        })
    }

    #[cfg(test)]
    pub fn raw_layers(&self, paths: &BTreeSet<&str>) -> (Vec<WeightedEdge>, Vec<WeightedEdge>) {
        let mut cochange = Vec::new();
        let mut learned = Vec::new();
        for (u, row) in self.cochange_rows().filter(|(u, _)| paths.contains(u)) {
            let present = row.into_iter().filter(|(v, _)| paths.contains(v));
            cochange.extend(present.map(|(v, w)| WeightedEdge::new(u, v, w)));
        }
        for (u, row) in self.learned_rows().filter(|(u, _)| paths.contains(u)) {
            let present = row.into_iter().filter(|(v, _)| paths.contains(v));
            learned.extend(
                present
                    .take(self.config.max_degree)
                    .map(|(v, w)| WeightedEdge::new(u, v, w)),
            );
        }
        (cochange, learned)
    }
}
