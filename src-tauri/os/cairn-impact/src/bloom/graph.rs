use crate::bloom::{nonnegative, BloomError, ObservationCoverage};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasherDefault, Hasher};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    pub path: String,
    pub crate_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WeightedEdge {
    pub from: String,
    pub to: String,
    pub weight: f64,
}

impl WeightedEdge {
    pub fn new(from: &str, to: &str, weight: f64) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
            weight,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Fusion {
    pub structural: f64,
    pub cochange: f64,
}

impl Default for Fusion {
    fn default() -> Self {
        Self {
            structural: 0.08,
            cochange: 1.0,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Layer {
    Structural,
    Cochange,
}

const LAYERS: [Layer; 2] = [Layer::Structural, Layer::Cochange];

#[derive(Debug, Clone, Copy)]
pub enum SeedKind {
    File,
    Symbol,
}

#[derive(Debug, Clone)]
pub struct Seed {
    pub kind: SeedKind,
    pub value: String,
    pub weight: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct QueryConfig {
    pub top_k: usize,
    pub first_gain: f64,
    pub second_gain: f64,
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            top_k: 20,
            first_gain: 0.65,
            second_gain: 0.20,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Contribution {
    pub seed: String,
    pub via: Option<String>,
    pub first_layer: Layer,
    pub second_layer: Option<Layer>,
    pub score: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FileRank {
    pub path: String,
    pub score: f64,
    pub one_hop: f64,
    pub two_hop: f64,
    pub contributions: Vec<Contribution>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CrateRank {
    pub name: String,
    pub score: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Ranking {
    pub cutoff: i64,
    pub since_days: u32,
    pub causal_tip: Option<String>,
    pub observations: ObservationCoverage,
    pub reduced_observations: bool,
    pub files: Vec<FileRank>,
    pub crates: Vec<CrateRank>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Edge {
    pub(crate) to: usize,
    weights: [f64; 2],
    total: f64,
}

pub(crate) type RawEdge = (usize, usize, f64);

#[derive(Default)]
pub(crate) struct IdHasher(u64);

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_usize(usize::from(byte));
        }
    }

    fn write_usize(&mut self, id: usize) {
        self.0 = (self.0.rotate_left(5) ^ id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}

pub(crate) type IdMap<V> = HashMap<usize, V, BuildHasherDefault<IdHasher>>;

pub(crate) type Order = (usize, usize);

pub(crate) struct RawEntry {
    order: Order,
    to: usize,
    layer: usize,
    weight: f64,
}

impl RawEntry {
    pub(crate) fn new(order: Order, to: usize, layer: usize, weight: f64) -> Self {
        Self {
            order,
            to,
            layer,
            weight,
        }
    }
}

pub(crate) fn sort_nodes(mut nodes: Vec<Node>) -> Result<Vec<Node>, BloomError> {
    nodes.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    if nodes.iter().any(|n| n.path.is_empty()) || nodes.windows(2).any(|w| w[0].path == w[1].path) {
        return Err(BloomError("empty or duplicate graph path".into()));
    }
    Ok(nodes)
}

pub(crate) fn index_paths(nodes: &[Node]) -> HashMap<String, usize> {
    nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.path.clone(), i))
        .collect()
}

pub(crate) fn resolve_edges(
    edges: &[WeightedEdge],
    id: impl Fn(&str) -> Option<usize>,
) -> Result<Vec<RawEdge>, BloomError> {
    let mut raw = Vec::with_capacity(edges.len());

    let mut recent: [Option<(&str, usize)>; 2] = [None; 2];
    for e in edges {
        if !nonnegative(e.weight) {
            return Err(BloomError("invalid edge weight".into()));
        }
        for (recent, path) in recent.iter_mut().zip([&e.from, &e.to]) {
            if recent.is_none_or(|(last, _)| last != path) {
                *recent = id(path).map(|id| (path.as_str(), id));
            }
        }
        let [Some((_, u)), Some((_, v))] = recent else {
            return Err(BloomError(format!(
                "unknown structural endpoint: {:?} -> {:?}",
                e.from, e.to
            )));
        };
        if u != v && e.weight > 0.0 {
            raw.push((u, v, e.weight));
        }
    }
    Ok(raw)
}

pub(crate) fn merge_strongest(edges: &mut Vec<RawEdge>) {
    edges.sort_unstable_by_key(|&(u, v, _)| (u, v));
    edges.dedup_by(|next, kept| {
        let same = (next.0, next.1) == (kept.0, kept.1);
        if same {
            kept.2 = kept.2.max(next.2);
        }
        same
    });
}

pub(crate) fn damp(indegree: usize) -> f64 {
    (indegree as f64 + 1.0).powf(-0.35)
}

pub(crate) type Shares = [f64; 2];

impl Edge {
    pub(crate) fn new(
        to: usize,
        shares: Shares,
        damping: [f64; 2],
        fusion: Fusion,
    ) -> Result<Self, BloomError> {
        let mix = [fusion.structural, fusion.cochange];
        let weights = std::array::from_fn(|layer| shares[layer] * damping[layer] * mix[layer]);
        let total: f64 = weights.iter().sum();
        if !total.is_finite() {
            return Err(BloomError("fused edge weight overflow".into()));
        }
        Ok(Self { to, weights, total })
    }
}

pub(crate) fn fuse(
    mut entries: Vec<RawEntry>,
    fusion: Fusion,
    damping: impl Fn(usize) -> [f64; 2],
) -> Result<(Vec<Edge>, Vec<Shares>), BloomError> {
    entries.sort_unstable_by_key(|e| (e.order, e.layer));
    let mut row_sum = [0.0; 2];
    for e in &entries {
        row_sum[e.layer] += e.weight;
    }
    if row_sum.iter().any(|s: &f64| !s.is_finite()) {
        return Err(BloomError("edge row weight overflow".into()));
    }
    let mut row = Vec::with_capacity(entries.len());
    let mut row_shares = Vec::with_capacity(entries.len());
    for group in entries.chunk_by(|a, b| a.to == b.to) {
        let to = group[0].to;
        let mut shares = [0.0; 2];
        for e in group {
            shares[e.layer] = e.weight / row_sum[e.layer];
        }
        let edge = Edge::new(to, shares, damping(to), fusion)?;
        if edge.total > 0.0 {
            row.push(edge);
            row_shares.push(shares);
        }
    }
    Ok((row, row_shares))
}

#[derive(Serialize, Deserialize)]
pub struct PreparedGraph {
    pub(crate) nodes: Vec<Node>,
    pub(crate) outgoing: Vec<Vec<Edge>>,
    pub(crate) cutoff: i64,
    pub(crate) since_days: u32,
    pub(crate) causal_tip: Option<String>,
    pub(crate) observations: ObservationCoverage,
}

#[derive(Debug)]
pub struct Graph {
    pub(crate) nodes: Vec<Node>,
    ids: HashMap<String, usize>,
    pub(crate) outgoing: Vec<Vec<Edge>>,
    pub(crate) cutoff: i64,
    pub(crate) since_days: u32,
    pub(crate) causal_tip: Option<String>,
    pub(crate) observations: ObservationCoverage,
}

impl Graph {
    pub fn from_prepared(input: PreparedGraph) -> Result<Self, BloomError> {
        let PreparedGraph {
            nodes,
            outgoing,
            cutoff,
            since_days,
            causal_tip,
            observations,
        } = input;
        if nodes.len() != outgoing.len()
            || nodes.iter().any(|node| node.path.is_empty())
            || nodes.windows(2).any(|pair| pair[0].path >= pair[1].path)
            || outgoing.iter().enumerate().any(|(id, row)| {
                row.windows(2).any(|pair| pair[0].to >= pair[1].to)
                    || row.iter().any(|edge| {
                        edge.to >= nodes.len()
                            || edge.to == id
                            || !edge.weights.into_iter().all(nonnegative)
                            || edge.total <= 0.0
                            || !edge.total.is_finite()
                            || edge.total != edge.weights.iter().sum::<f64>()
                    })
            })
        {
            return Err(BloomError("invalid prepared graph inputs".into()));
        }
        let ids = index_paths(&nodes);
        Ok(Self {
            nodes,
            ids,
            outgoing,
            cutoff,
            since_days,
            causal_tip,
            observations,
        })
    }

    pub fn node_id(&self, path: &str) -> Option<usize> {
        self.ids.get(path).copied()
    }

    #[cfg(test)]
    pub fn edge_weights(&self, from: usize, to: usize) -> Option<[f64; 2]> {
        let row = self.outgoing.get(from)?;
        row.binary_search_by_key(&to, |e| e.to)
            .ok()
            .map(|i| row[i].weights)
    }

    #[cfg(test)]
    pub fn query(&self, seeds: &[Seed], cfg: QueryConfig) -> Result<Ranking, BloomError> {
        let (files, crates) = rank(self, seeds, cfg, |_| true)?;
        Ok(self.ranking(files, crates))
    }

    pub(crate) fn ranking(&self, files: Vec<FileRank>, crates: Vec<CrateRank>) -> Ranking {
        Ranking {
            cutoff: self.cutoff,
            since_days: self.since_days,
            causal_tip: self.causal_tip.clone(),
            observations: self.observations.clone(),
            reduced_observations: self.observations.reduced(),
            files,
            crates,
        }
    }
}

pub(crate) trait Topology {
    fn size(&self) -> usize;
    fn order(&self, id: usize) -> Order;
    fn node(&self, id: usize) -> &Node;
    fn resolve(&self, kind: SeedKind, value: &str) -> Option<Cow<'_, [usize]>>;

    fn row(&self, id: usize) -> Result<Cow<'_, [Edge]>, BloomError>;
}

#[cfg(test)]
impl Topology for Graph {
    fn size(&self) -> usize {
        self.nodes.len()
    }

    fn order(&self, id: usize) -> Order {
        (id, 0)
    }

    fn node(&self, id: usize) -> &Node {
        &self.nodes[id]
    }

    fn resolve(&self, kind: SeedKind, value: &str) -> Option<Cow<'_, [usize]>> {
        match kind {
            SeedKind::File => self
                .ids
                .get(value)
                .map(std::slice::from_ref)
                .map(Cow::Borrowed),
            SeedKind::Symbol => None,
        }
    }

    fn row(&self, id: usize) -> Result<Cow<'_, [Edge]>, BloomError> {
        Ok(Cow::Borrowed(&self.outgoing[id]))
    }
}

pub(crate) fn rank(
    graph: &impl Topology,
    seeds: &[Seed],
    cfg: QueryConfig,
    eligible: impl Fn(&str) -> bool,
) -> Result<(Vec<FileRank>, Vec<CrateRank>), BloomError> {
    if ![cfg.first_gain, cfg.second_gain]
        .into_iter()
        .all(nonnegative)
    {
        return Err(BloomError("invalid hop gain".into()));
    }
    let mut resolved: BTreeMap<Order, (usize, f64)> = BTreeMap::new();
    for seed in seeds {
        if !nonnegative(seed.weight) {
            return Err(BloomError("invalid seed weight".into()));
        }
        let ids = graph
            .resolve(seed.kind, &seed.value)
            .ok_or_else(|| BloomError(format!("unknown {:?} seed {:?}", seed.kind, seed.value)))?;
        if seed.weight > 0.0 {
            for &id in ids.iter() {
                resolved.entry(graph.order(id)).or_insert((id, 0.0)).1 +=
                    seed.weight / ids.len() as f64;
            }
        }
    }
    let mut hops = vec![[0.0; 2]; graph.size()];
    let mut seen = vec![false; graph.size()];

    let in_order = |seen: &[bool]| {
        let ids = seen.iter().enumerate().filter(|(_, &seen)| seen);
        let mut reached: Vec<_> = ids.map(|(id, _)| (graph.order(id), id)).collect();
        reached.sort();
        reached
    };
    let mut eligibility = vec![None; graph.size()];
    let mut permitted =
        |id: usize| *eligibility[id].get_or_insert_with(|| eligible(&graph.node(id).path));
    let mut rows = IdMap::default();
    for &(u, s) in resolved.values() {
        let row = graph.row(u)?;
        for e in row.iter().filter(|e| permitted(e.to)) {
            seen[e.to] = true;
            hops[e.to][0] += s * e.total;
        }
        rows.insert(u, row);
    }
    for (_, u) in in_order(&seen) {
        let w = hops[u][0];
        let row = match rows.entry(u) {
            std::collections::hash_map::Entry::Occupied(row) => row.into_mut(),
            std::collections::hash_map::Entry::Vacant(slot) => slot.insert(graph.row(u)?),
        };
        for e in row.iter().filter(|e| permitted(e.to)) {
            seen[e.to] = true;
            hops[e.to][1] += w * e.total;
        }
    }
    let mut files = Vec::new();
    let mut by_crate: Vec<(&str, f64)> = Vec::new();
    let mut crate_slots: HashMap<&str, usize> = HashMap::new();
    let mut slot = 0;
    for (order, id) in in_order(&seen) {
        let [h1, h2] = hops[id];
        let score = h1 * cfg.first_gain + h2 * cfg.second_gain;
        if !score.is_finite() {
            return Err(BloomError("query score overflow".into()));
        }
        if score == 0.0 || resolved.contains_key(&order) {
            continue;
        }
        if let Some(name) = graph.node(id).crate_name.as_deref() {
            if by_crate.get(slot).is_none_or(|(last, _)| *last != name) {
                slot = *crate_slots.entry(name).or_insert(by_crate.len());
                if slot == by_crate.len() {
                    by_crate.push((name, 0.0));
                }
            }
            by_crate[slot].1 += score;
        }
        files.push((order, id, score, h1, h2));
    }
    let strongest = |a: &(Order, usize, f64, f64, f64), b: &(Order, usize, f64, f64, f64)| {
        b.2.total_cmp(&a.2).then_with(|| a.0.cmp(&b.0))
    };
    if cfg.top_k < files.len() {
        files.select_nth_unstable_by(cfg.top_k, strongest);
        files.truncate(cfg.top_k);
    }
    files.sort_unstable_by(strongest);
    let mut ranked = vec![usize::MAX; graph.size()];
    for (i, &(_, id, ..)) in files.iter().enumerate() {
        ranked[id] = i;
    }
    let mut files: Vec<_> = files
        .into_iter()
        .map(|(_, id, score, h1, h2)| FileRank {
            path: graph.node(id).path.clone(),
            score,
            one_hop: h1,
            two_hop: h2,
            contributions: Vec::new(),
        })
        .collect();

    for &(u, s) in resolved.values() {
        for a in rows[&u].iter().filter(|a| eligibility[a.to] == Some(true)) {
            if let Some(file) = files.get_mut(ranked[a.to]) {
                for (first_layer, w) in LAYERS.into_iter().zip(a.weights) {
                    let score = s * w * cfg.first_gain;
                    if score > 0.0 {
                        file.contributions.push(Contribution {
                            seed: graph.node(u).path.clone(),
                            via: None,
                            first_layer,
                            second_layer: None,
                            score,
                        });
                    }
                }
            }
            if cfg.second_gain == 0.0 {
                continue;
            }
            for b in rows[&a.to].iter() {
                let Some(file) = files.get_mut(ranked[b.to]) else {
                    continue;
                };
                for (first_layer, w) in LAYERS.into_iter().zip(a.weights).filter(|(_, w)| *w > 0.0)
                {
                    for (second_layer, v) in
                        LAYERS.into_iter().zip(b.weights).filter(|(_, v)| *v > 0.0)
                    {
                        let score = s * w * v * cfg.second_gain;
                        if score > 0.0 {
                            file.contributions.push(Contribution {
                                seed: graph.node(u).path.clone(),
                                via: Some(graph.node(a.to).path.clone()),
                                first_layer,
                                second_layer: Some(second_layer),
                                score,
                            });
                        }
                    }
                }
            }
        }
    }
    let mut crates: Vec<_> = by_crate
        .into_iter()
        .map(|(name, score)| CrateRank {
            name: name.into(),
            score,
        })
        .collect();
    if crates.iter().any(|r| !r.score.is_finite()) {
        return Err(BloomError("crate score overflow".into()));
    }
    crates.sort_unstable_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.name.cmp(&b.name))
    });
    crates.truncate(cfg.top_k);
    Ok((files, crates))
}

fn both(out: &mut Vec<WeightedEdge>, a: &str, b: &str, ab: f64, ba: f64) {
    out.push(WeightedEdge::new(a, b, ab));
    out.push(WeightedEdge::new(b, a, ba));
}

pub fn workspace_edges(nodes: &[Node], dependencies: &[(String, String)]) -> Vec<WeightedEdge> {
    let active: BTreeSet<_> = nodes.iter().map(|n| n.path.as_str()).collect();
    let mut edges = Vec::new();
    for &p in &active {
        let dir = if p == "Cargo.toml" {
            ""
        } else if let Some(dir) = p.strip_suffix("/Cargo.toml") {
            dir
        } else {
            continue;
        };
        for root in ["src/lib.rs", "src/main.rs"] {
            let root = if dir.is_empty() {
                root.to_string()
            } else {
                format!("{dir}/{root}")
            };
            if active.contains(root.as_str()) {
                both(&mut edges, p, &root, 0.9, 0.6);
                break;
            }
        }
    }
    for (a, b) in dependencies {
        if active.contains(a.as_str()) && active.contains(b.as_str()) {
            both(&mut edges, a, b, 0.35, 0.25);
        }
    }
    edges
}
