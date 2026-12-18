use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::vector::cosine_similarity;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PositionKind {
    User,
    Agent,
    Change,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PositionMeta {
    pub(crate) session_id: String,
    pub(crate) kind: PositionKind,
    pub(crate) weight: f32,
}

impl PositionMeta {
    pub(crate) fn new(session_id: impl Into<String>, kind: PositionKind, weight: f32) -> Self {
        Self {
            session_id: session_id.into(),
            kind,
            weight,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PositionConfig {
    alpha_fast: f32,
    alpha_slow: f32,
    pivot_threshold: f32,
    pivot_boost: f32,
    role_user: f32,
    role_agent: f32,
    role_change: f32,
}

impl Default for PositionConfig {
    fn default() -> Self {
        Self {
            alpha_fast: 0.45,
            alpha_slow: 0.12,
            pivot_threshold: 0.55,
            pivot_boost: 3.0,
            role_user: 2.0,
            role_agent: 1.0,
            role_change: 1.2,
        }
    }
}

impl PositionConfig {
    fn role_multiplier(&self, kind: PositionKind) -> f32 {
        match kind {
            PositionKind::User => self.role_user,
            PositionKind::Agent => self.role_agent,
            PositionKind::Change => self.role_change,
        }
    }

    pub(crate) fn weight_for(&self, kind: PositionKind, tokens: Option<i32>, text: &str) -> f32 {
        substance_units(tokens, text) * self.role_multiplier(kind)
    }
}

fn substance_units(tokens: Option<i32>, text: &str) -> f32 {
    let raw = match tokens {
        Some(t) if t > 0 => t as f32,
        _ => text.chars().count() as f32 / 4.0,
    };
    raw.max(1.0)
}

fn normalize(v: &[f32]) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm == 0.0 {
        v.to_vec()
    } else {
        v.iter().map(|x| x / norm).collect()
    }
}

fn lerp(a: &[f32], b: &[f32], t: f32) -> Vec<f32> {
    a.iter().zip(b).map(|(x, y)| x + (y - x) * t).collect()
}

#[derive(Debug, Clone)]
pub struct SessionLive {
    fast: Vec<f32>,
    slow: Vec<f32>,
    owner_uri: Option<String>,
    last_seen: Instant,
    dirty: bool,
}

impl SessionLive {
    fn new(owner_uri: Option<String>, now: Instant) -> Self {
        Self {
            fast: Vec::new(),
            slow: Vec::new(),
            owner_uri,
            last_seen: now,
            dirty: false,
        }
    }

    fn fold(&mut self, v: &[f32], cfg: &PositionConfig, now: Instant) -> Vec<f32> {
        let v = normalize(v);
        if self.fast.is_empty() || self.slow.is_empty() {
            self.fast = v.clone();
            self.slow = v;
        } else {
            let slow_sim = cosine_similarity(&self.slow, &v);
            let alpha_slow = if slow_sim < cfg.pivot_threshold {
                (cfg.alpha_slow * cfg.pivot_boost).min(1.0)
            } else {
                cfg.alpha_slow
            };
            self.fast = normalize(&lerp(&self.fast, &v, cfg.alpha_fast));
            self.slow = normalize(&lerp(&self.slow, &v, alpha_slow));
        }
        self.last_seen = now;
        self.dirty = true;
        self.current_pos()
    }

    fn current_pos(&self) -> Vec<f32> {
        match (self.fast.is_empty(), self.slow.is_empty()) {
            (true, true) => Vec::new(),
            (true, false) => self.slow.clone(),
            (false, true) => self.fast.clone(),
            (false, false) => {
                let sum: Vec<f32> = self
                    .fast
                    .iter()
                    .zip(&self.slow)
                    .map(|(a, b)| a + b)
                    .collect();
                normalize(&sum)
            }
        }
    }

    fn seed(&mut self, pos: &[f32]) {
        let p = normalize(pos);
        self.fast = p.clone();
        self.slow = p;
    }
}

#[derive(Debug, Clone)]
pub struct OwnerAccum {
    sum: Vec<f32>,
    weight: f32,
    last_seen: Instant,
    dirty: bool,
}

impl OwnerAccum {
    fn new(now: Instant) -> Self {
        Self {
            sum: Vec::new(),
            weight: 0.0,
            last_seen: now,
            dirty: false,
        }
    }

    fn accumulate(&mut self, v: &[f32], w: f32, now: Instant) {
        let v = normalize(v);
        if self.sum.len() != v.len() {
            self.sum = vec![0.0; v.len()];
        }
        for (s, x) in self.sum.iter_mut().zip(&v) {
            *s += w * x;
        }
        self.weight += w;
        self.last_seen = now;
        self.dirty = true;
    }

    fn summary_vector(&self) -> Vec<f32> {
        self.sum.clone()
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct EvictionFlush {
    pub(crate) sessions: Vec<(String, Vec<f32>)>,
    pub(crate) owners: Vec<(String, Vec<f32>)>,
    pub(crate) space: Option<(String, u32)>,
}

pub(crate) struct PositionEngine {
    sessions: HashMap<String, SessionLive>,
    owners: HashMap<String, OwnerAccum>,
    cfg: PositionConfig,
    space: Option<(String, u32)>,
}

impl PositionEngine {
    pub(crate) fn new(cfg: PositionConfig) -> Self {
        Self {
            sessions: HashMap::new(),
            owners: HashMap::new(),
            cfg,
            space: None,
        }
    }

    pub(crate) fn note_space(&mut self, model: &str, dims: u32) {
        let changed = self
            .space
            .as_ref()
            .is_none_or(|(known, width)| known != model || *width != dims);
        if !changed {
            return;
        }
        if self.space.is_some() {
            self.sessions.clear();
            self.owners.clear();
        }
        self.space = Some((model.to_string(), dims));
    }

    pub(crate) fn space(&self) -> Option<(String, u32)> {
        self.space.clone()
    }

    pub(crate) fn has_session(&self, session_id: &str) -> bool {
        self.sessions.contains_key(session_id)
    }

    pub(crate) fn register_session(
        &mut self,
        session_id: &str,
        owner_uri: Option<String>,
        seed: Option<Vec<f32>>,
        now: Instant,
    ) {
        let mut live = SessionLive::new(owner_uri, now);
        if let Some(seed) = seed.filter(|s| !s.is_empty()) {
            live.seed(&seed);
        }
        self.sessions.insert(session_id.to_string(), live);
    }

    pub(crate) fn has_owner(&self, uri: &str) -> bool {
        self.owners.contains_key(uri)
    }

    pub(crate) fn seed_owner(&mut self, uri: &str, sum: Vec<f32>, now: Instant) {
        if sum.is_empty() {
            return;
        }
        let weight = sum.iter().map(|x| x * x).sum::<f32>().sqrt();
        self.owners.insert(
            uri.to_string(),
            OwnerAccum {
                sum,
                weight,
                last_seen: now,
                dirty: false,
            },
        );
    }

    pub(crate) fn fold(
        &mut self,
        session_id: &str,
        v: &[f32],
        weight: f32,
        now: Instant,
    ) -> Option<Vec<f32>> {
        let live = self.sessions.get_mut(session_id)?;
        let pos = live.fold(v, &self.cfg, now);
        if let Some(uri) = live.owner_uri.clone() {
            self.owners
                .entry(uri)
                .or_insert_with(|| OwnerAccum::new(now))
                .accumulate(v, weight, now);
        }
        Some(pos)
    }

    pub(crate) fn take_dirty_sessions(&mut self) -> Vec<(String, Vec<f32>)> {
        let mut out = Vec::new();
        for (id, live) in self.sessions.iter_mut() {
            if live.dirty {
                out.push((id.clone(), live.current_pos()));
                live.dirty = false;
            }
        }
        out
    }

    pub(crate) fn take_dirty_owners(&mut self) -> Vec<(String, Vec<f32>)> {
        let mut out = Vec::new();
        for (uri, accum) in self.owners.iter_mut() {
            if accum.dirty {
                out.push((uri.clone(), accum.summary_vector()));
                accum.dirty = false;
            }
        }
        out
    }

    pub(crate) fn evict_idle(&mut self, now: Instant, ttl: Duration) -> EvictionFlush {
        let stale_sessions: Vec<String> = self
            .sessions
            .iter()
            .filter(|(_, l)| now.duration_since(l.last_seen) >= ttl)
            .map(|(id, _)| id.clone())
            .collect();
        let mut sessions = Vec::new();
        for id in stale_sessions {
            if let Some(live) = self.sessions.remove(&id) {
                sessions.push((id, live.current_pos()));
            }
        }

        let stale_owners: Vec<String> = self
            .owners
            .iter()
            .filter(|(_, a)| now.duration_since(a.last_seen) >= ttl)
            .map(|(uri, _)| uri.clone())
            .collect();
        let mut owners = Vec::new();
        for uri in stale_owners {
            if let Some(accum) = self.owners.remove(&uri) {
                owners.push((uri, accum.summary_vector()));
            }
        }

        EvictionFlush {
            sessions,
            owners,
            space: self.space.clone(),
        }
    }

    pub(crate) fn drain_all(&mut self) -> EvictionFlush {
        let sessions = self
            .sessions
            .drain()
            .map(|(id, l)| (id, l.current_pos()))
            .collect();
        let owners = self
            .owners
            .drain()
            .map(|(uri, a)| (uri, a.summary_vector()))
            .collect();
        EvictionFlush {
            sessions,
            owners,
            space: self.space.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approx(a: &[f32], b: &[f32]) -> bool {
        a.len() == b.len() && a.iter().zip(b).all(|(x, y)| (x - y).abs() < 1e-5)
    }

    #[test]
    fn substance_units_prefers_tokens_then_length_floored() {
        assert_eq!(substance_units(Some(120), ""), 120.0);
        assert_eq!(substance_units(None, "abcdefgh"), 2.0);
        assert_eq!(substance_units(None, ""), 1.0);
        assert_eq!(substance_units(Some(0), "abcd"), 1.0);
    }

    #[test]
    fn a_batch_from_another_space_drops_everything_held() {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let now = Instant::now();
        engine.note_space("m1", 2);
        engine.register_session("s1", Some("cairn://p/k/1/1/n".into()), None, now);
        engine.fold("s1", &[1.0, 0.0], 1.0, now);
        engine.note_space("m1", 2);
        assert!(engine.has_session("s1"), "the same space keeps its state");

        engine.note_space("m2", 2);
        assert!(!engine.has_session("s1"));
        assert!(!engine.has_owner("cairn://p/k/1/1/n"));
        assert_eq!(engine.space(), Some(("m2".to_string(), 2)));
        assert!(engine.take_dirty_sessions().is_empty());
        assert!(engine.take_dirty_owners().is_empty());
    }

    #[test]
    fn pivot_reanchors_slow_on_low_similarity() {
        let cfg = PositionConfig::default();
        let now = Instant::now();

        let mut boosted = PositionEngine::new(cfg.clone());
        boosted.register_session("s", None, None, now);
        boosted.fold("s", &[1.0, 0.0], 1.0, now);
        boosted.fold("s", &[0.0, 1.0], 1.0, now);
        let slow_boosted = boosted.sessions["s"].slow.clone();
        let sim_boosted = cosine_similarity(&slow_boosted, &[0.0, 1.0]);

        let mut calm = PositionEngine::new(cfg);
        calm.register_session("s", None, None, now);
        calm.fold("s", &[1.0, 0.0], 1.0, now);
        calm.fold("s", &[0.99, 0.01], 1.0, now);
        let slow_calm = calm.sessions["s"].slow.clone();
        let sim_calm = cosine_similarity(&slow_calm, &[0.0, 1.0]);

        assert!(sim_boosted > 0.4, "boosted slow sim {sim_boosted}");
        assert!(sim_calm < 0.2, "calm slow sim {sim_calm}");
    }

    #[test]
    fn no_owner_uri_skips_summary_but_tracks_live() {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let now = Instant::now();
        engine.register_session("s", None, None, now);
        assert!(engine.fold("s", &[1.0, 0.0], 1.0, now).is_some());
        assert!(engine.owners.is_empty());
    }

    #[test]
    fn register_seed_sets_live_position_only() {
        let now = Instant::now();
        let mut engine = PositionEngine::new(PositionConfig::default());
        engine.register_session(
            "s",
            Some("cairn://p/proj/1/1/builder".to_string()),
            Some(vec![0.0, 5.0]),
            now,
        );
        assert!(approx(&engine.sessions["s"].current_pos(), &[0.0, 1.0]));
        assert!(engine.owners.is_empty());
    }

    #[test]
    fn summary_survives_evict_reload_losslessly() {
        let now = Instant::now();
        let mut engine = PositionEngine::new(PositionConfig::default());
        engine.register_session("s", Some("o".to_string()), None, now);
        engine.fold("s", &[1.0, 0.0], 10.0, now);
        let flush = engine.evict_idle(now, Duration::from_secs(0));
        let (_, persisted) = &flush.owners[0];
        assert!(
            approx(persisted, &[10.0, 0.0]),
            "persisted raw sum {persisted:?}"
        );

        let mut reloaded = PositionEngine::new(PositionConfig::default());
        reloaded.register_session("s2", Some("o".to_string()), None, now);
        reloaded.seed_owner("o", persisted.clone(), now);
        reloaded.fold("s2", &[0.0, 1.0], 1.0, now);
        let c = normalize(&reloaded.owners["o"].sum);
        assert!(c[0] > 0.95, "reloaded history should dominate, got {c:?}");
    }

    #[test]
    fn dirty_draining_clears_flags() {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let now = Instant::now();
        engine.register_session("s", Some("owner".to_string()), None, now);
        engine.fold("s", &[1.0, 0.0], 1.0, now);
        assert_eq!(engine.take_dirty_sessions().len(), 1);
        assert_eq!(engine.take_dirty_owners().len(), 1);
        assert!(engine.take_dirty_sessions().is_empty());
        assert!(engine.take_dirty_owners().is_empty());
    }

    #[test]
    fn evict_idle_flushes_and_removes() {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let now = Instant::now();
        engine.register_session("s", Some("owner".to_string()), None, now);
        engine.fold("s", &[1.0, 0.0], 1.0, now);
        let flush = engine.evict_idle(now, Duration::from_secs(0));
        assert_eq!(flush.sessions.len(), 1);
        assert_eq!(flush.owners.len(), 1);
        assert!(engine.sessions.is_empty());
        assert!(engine.owners.is_empty());
    }

    #[test]
    fn evict_idle_keeps_fresh_entries() {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let now = Instant::now();
        engine.register_session("s", Some("owner".to_string()), None, now);
        engine.fold("s", &[1.0, 0.0], 1.0, now);
        let flush = engine.evict_idle(now, Duration::from_secs(3600));
        assert!(flush.sessions.is_empty());
        assert!(flush.owners.is_empty());
        assert!(engine.has_session("s"));
    }

    #[test]
    fn drain_all_empties_engine() {
        let mut engine = PositionEngine::new(PositionConfig::default());
        let now = Instant::now();
        engine.register_session("a", Some("o1".to_string()), None, now);
        engine.register_session("b", Some("o2".to_string()), None, now);
        engine.fold("a", &[1.0, 0.0], 1.0, now);
        engine.fold("b", &[0.0, 1.0], 1.0, now);
        let flush = engine.drain_all();
        assert_eq!(flush.sessions.len(), 2);
        assert_eq!(flush.owners.len(), 2);
        assert!(engine.sessions.is_empty());
    }
}
