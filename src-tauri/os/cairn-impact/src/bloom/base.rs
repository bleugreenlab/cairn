use crate::bloom::graph::{
    damp, fuse, index_paths, merge_strongest, rank, resolve_edges, sort_nodes, Edge, IdMap, Order,
    PreparedGraph, RawEdge, RawEntry, Shares, Topology,
};
use crate::bloom::{
    nonnegative, BloomError, Fusion, Graph, Node, ObservationCoverage, QueryConfig, Ranking,
    Replay, Seed, SeedKind, WeightedEdge,
};
use serde::{Deserialize, Serialize, Serializer};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BranchOverlay {
    pub files: Vec<Node>,

    pub deleted: Vec<String>,

    pub structural: Vec<WeightedEdge>,
}

type Rows = Vec<Vec<(usize, f64)>>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BaseInputs<'a> {
    nodes: Cow<'a, [Node]>,
    structural: Cow<'a, [RawEdge]>,

    history_paths: Cow<'a, [String]>,
    history: Cow<'a, Rows>,
    max_degree: usize,
    fusion: Fusion,
    cutoff: i64,
    since_days: u32,
    causal_tip: Option<String>,
    observations: ObservationCoverage,
}

#[derive(Debug, Deserialize)]
#[serde(try_from = "BaseInputs")]
pub struct BaseGraph {
    graph: Graph,

    shares: Vec<Vec<Shares>>,
    fusion: Fusion,

    structural: Vec<RawEdge>,

    links: Rows,
    links_in: Rows,
    link_sums: Vec<f64>,
    history_paths: Vec<String>,
    history_ids: HashMap<String, usize>,

    history: Rows,
    history_in: Vec<Vec<usize>>,
    max_degree: usize,
    indegree: Vec<[usize; 2]>,
    damping: Vec<[f64; 2]>,
}

impl Serialize for BaseGraph {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        BaseInputs {
            nodes: Cow::Borrowed(&self.graph.nodes),
            structural: Cow::Borrowed(&self.structural),
            history_paths: Cow::Borrowed(&self.history_paths),
            history: Cow::Borrowed(&self.history),
            max_degree: self.max_degree,
            fusion: self.fusion,
            cutoff: self.graph.cutoff,
            since_days: self.graph.since_days,
            causal_tip: self.graph.causal_tip.clone(),
            observations: self.graph.observations.clone(),
        }
        .serialize(serializer)
    }
}

impl BaseInputs<'_> {
    fn validate(&self) -> Result<(), BloomError> {
        let invalid = |what: &str| Err(BloomError(format!("invalid base graph: {what}")));
        let nodes = &self.nodes;
        if nodes.iter().any(|n| n.path.is_empty())
            || nodes.windows(2).any(|w| w[0].path >= w[1].path)
        {
            return invalid("node paths");
        }
        if self.structural.iter().any(|&(u, v, w)| {
            u == v || u >= nodes.len() || v >= nodes.len() || !nonnegative(w) || w == 0.0
        }) || self
            .structural
            .windows(2)
            .any(|w| (w[0].0, w[0].1) >= (w[1].0, w[1].1))
        {
            return invalid("structural edges");
        }
        let absent = |p: &String| nodes.binary_search_by(|n| n.path.cmp(p)).is_err();
        if self.history_paths.iter().any(|p| p.is_empty())
            || self.history_paths.windows(2).any(|w| w[0] >= w[1])
            || !self.history_paths.iter().all(absent)
        {
            return invalid("history paths");
        }
        let universe = nodes.len() + self.history_paths.len();
        if self.history.len() != universe {
            return invalid("history rows");
        }
        let mut last_row = vec![usize::MAX; universe];
        for (u, row) in self.history.iter().enumerate() {
            if row.len() > self.max_degree {
                return invalid("history degree");
            }
            for &(v, w) in row {
                if v >= universe
                    || v == u
                    || !nonnegative(w)
                    || w == 0.0
                    || std::mem::replace(&mut last_row[v], u) == u
                {
                    return invalid("history edge");
                }
            }
        }
        let mix = [self.fusion.structural, self.fusion.cochange];
        if !mix.into_iter().all(nonnegative) {
            return Err(BloomError("invalid fusion weight".into()));
        }
        Ok(())
    }
}

impl TryFrom<BaseInputs<'_>> for BaseGraph {
    type Error = BloomError;

    fn try_from(input: BaseInputs<'_>) -> Result<Self, BloomError> {
        input.validate()?;
        let nodes = input.nodes.into_owned();
        let n = nodes.len();
        let structural = input.structural.into_owned();
        let history = input.history.into_owned();
        let history_paths = input.history_paths.into_owned();

        let mut links = vec![Vec::new(); n];
        let mut links_in = vec![Vec::new(); n];
        let mut link_sums = vec![0.0; n];
        let mut indegree = vec![[0; 2]; n];
        for &(u, v, w) in &structural {
            links[u].push((v, w));
            links_in[v].push((u, w));
            link_sums[u] += w;
            indegree[v][0] += 1;
        }
        let mut history_in = vec![Vec::new(); history.len()];
        for (u, row) in history.iter().enumerate() {
            for &(v, _) in row {
                history_in[v].push(u);
                if u < n && v < n {
                    indegree[v][1] += 1;
                }
            }
        }
        let damping: Vec<_> = indegree.iter().map(|d| d.map(damp)).collect();
        let mut outgoing = Vec::with_capacity(n);
        let mut shares = Vec::with_capacity(n);
        for u in 0..n {
            let mut entries: Vec<_> = links[u]
                .iter()
                .map(|&(v, w)| RawEntry::new(base_order(v), v, 0, w))
                .collect();
            entries.extend(
                history[u]
                    .iter()
                    .copied()
                    .filter(|&(v, _)| v < n)
                    .map(|(v, w)| RawEntry::new(base_order(v), v, 1, w)),
            );
            let (row, row_shares) = fuse(entries, input.fusion, |v| damping[v])?;
            outgoing.push(row);
            shares.push(row_shares);
        }
        let graph = Graph::from_prepared(PreparedGraph {
            nodes,
            outgoing,
            cutoff: input.cutoff,
            since_days: input.since_days,
            causal_tip: input.causal_tip,
            observations: input.observations,
        })?;
        let history_ids = history_paths
            .iter()
            .enumerate()
            .map(|(i, p)| (p.clone(), n + i))
            .collect();
        Ok(Self {
            graph,
            shares,
            fusion: input.fusion,
            structural,
            links,
            links_in,
            link_sums,
            history_paths,
            history_ids,
            history,
            history_in,
            max_degree: input.max_degree,
            indegree,
            damping,
        })
    }
}

fn base_order(id: usize) -> Order {
    (id, usize::MAX)
}

impl BaseGraph {
    pub fn build(
        nodes: Vec<Node>,
        structural: Vec<WeightedEdge>,
        replay: &Replay,
        fusion: Fusion,
    ) -> Result<Self, BloomError> {
        let nodes = sort_nodes(nodes)?;
        let ids = index_paths(&nodes);
        let mut structural = resolve_edges(&structural, |p| ids.get(p).copied())?;
        merge_strongest(&mut structural);
        Self::assemble(nodes, structural, replay, fusion)
    }

    fn assemble(
        nodes: Vec<Node>,
        structural: Vec<RawEdge>,
        replay: &Replay,
        fusion: Fusion,
    ) -> Result<Self, BloomError> {
        let candidates: Vec<_> = replay.cochange_rows().collect();
        let mut ids = index_paths(&nodes);
        let mut history_paths = BTreeSet::new();
        for (u, row) in &candidates {
            for path in std::iter::once(u).chain(row.iter().map(|(v, _)| v)) {
                if !ids.contains_key(*path) {
                    history_paths.insert(*path);
                }
            }
        }
        let history_paths: Vec<String> = history_paths.into_iter().map(Into::into).collect();
        for (i, path) in history_paths.iter().enumerate() {
            ids.insert(path.clone(), nodes.len() + i);
        }
        let mut history = vec![Vec::new(); ids.len()];
        for (u, row) in candidates {
            history[ids[u]] = row
                .into_iter()
                .filter(|&(_, w)| w != 0.0)
                .map(|(v, w)| (ids[v], w))
                .collect();
        }
        BaseInputs {
            nodes: Cow::Owned(nodes),
            structural: Cow::Owned(structural),
            history_paths: Cow::Owned(history_paths),
            history: Cow::Owned(history),
            max_degree: replay.max_degree(),
            fusion,
            cutoff: replay.cutoff,
            since_days: replay.since_days,
            causal_tip: replay.causal_tip.clone(),
            observations: replay.coverage.clone(),
        }
        .try_into()
    }

    #[cfg(test)]
    pub fn advance(&mut self, changes: &BranchOverlay, replay: &Replay) -> Result<(), BloomError> {
        let view = OverlayView::new(self, changes)?;
        let listed = |id: usize| view.flags[id] & LISTED != 0;
        let base = &self.graph.nodes;
        let nodes = sort_nodes(
            (0..base.len())
                .filter(|&id| !listed(id))
                .map(|id| &base[id])
                .chain(&changes.files)
                .cloned()
                .collect(),
        )?;
        let ids = index_paths(&nodes);
        let kept: Vec<_> = base.iter().map(|n| ids.get(&n.path).copied()).collect();
        let mut structural = resolve_edges(&changes.structural, |p| ids.get(p).copied())?;
        for &(u, v, w) in &self.structural {
            if let (false, false, Some(u), Some(v)) = (listed(u), listed(v), kept[u], kept[v]) {
                structural.push((u, v, w));
            }
        }
        merge_strongest(&mut structural);
        *self = Self::assemble(nodes, structural, replay, self.fusion)?;
        Ok(())
    }

    #[cfg(test)]
    pub fn structural_edges(&self, path: &str) -> Vec<WeightedEdge> {
        let Some(id) = self.graph.node_id(path) else {
            return Vec::new();
        };
        let nodes = &self.graph.nodes;
        self.links[id]
            .iter()
            .map(|&(v, w)| (id, v, w))
            .chain(self.links_in[id].iter().map(|&(u, w)| (u, id, w)))
            .map(|(u, v, w)| WeightedEdge::new(&nodes[u].path, &nodes[v].path, w))
            .collect()
    }

    #[cfg(test)]
    pub fn edge_weights(&self, from: usize, to: usize) -> Option<[f64; 2]> {
        self.graph.edge_weights(from, to)
    }

    #[cfg(test)]
    pub fn query(&self, seeds: &[Seed], cfg: QueryConfig) -> Result<Ranking, BloomError> {
        self.graph.query(seeds, cfg)
    }

    pub fn query_with_overlay(
        &self,
        overlay: &BranchOverlay,
        seeds: &[Seed],
        cfg: QueryConfig,
        eligible: impl Fn(&str) -> bool,
    ) -> Result<Ranking, BloomError> {
        let view = OverlayView::new(self, overlay)?;
        let (files, crates) = rank(&view, seeds, cfg, eligible)?;
        Ok(self.graph.ranking(files, crates))
    }
}

const PRESENT: u8 = 1;

const LISTED: u8 = 2;

const TOGGLED: u8 = 4;

const ROW: u8 = 8;

const COLUMN: u8 = 16;

#[derive(Clone, Copy)]
struct Change {
    from: usize,
    to: usize,
    old: f64,
    new: f64,
}

struct OverlayView<'a> {
    base: &'a BaseGraph,
    flags: Vec<u8>,
    files: IdMap<&'a Node>,
    new_ids: HashMap<&'a str, usize>,
    order: IdMap<Order>,

    changes: Vec<Change>,
    damping: IdMap<[f64; 2]>,
}

impl<'a> OverlayView<'a> {
    fn new(base: &'a BaseGraph, overlay: &'a BranchOverlay) -> Result<Self, BloomError> {
        let nodes = &base.graph.nodes;
        let mut files: Vec<_> = overlay.files.iter().collect();
        files.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        let deleted: BTreeSet<_> = overlay.deleted.iter().map(String::as_str).collect();
        if deleted.contains("")
            || files.iter().any(|n| n.path.is_empty())
            || files.windows(2).any(|w| w[0].path == w[1].path)
        {
            return Err(BloomError("empty or duplicate overlay path".into()));
        }
        if let Some(n) = files.iter().find(|n| deleted.contains(n.path.as_str())) {
            return Err(BloomError(format!(
                "overlay both supplies and deletes {:?}",
                n.path
            )));
        }
        let mut view = Self {
            base,
            flags: vec![PRESENT; nodes.len()],
            files: IdMap::default(),
            new_ids: HashMap::new(),
            order: IdMap::default(),
            changes: Vec::new(),
            damping: IdMap::default(),
        };
        let universe = nodes.len() + base.history_paths.len();
        view.flags.resize(universe, 0);
        let mut toggled = Vec::new();
        for (rank, node) in files.into_iter().enumerate() {
            let id = view.id(&node.path).unwrap_or_else(|| {
                view.flags.push(0);
                view.new_ids.insert(&node.path, view.flags.len() - 1);
                view.flags.len() - 1
            });
            view.flags[id] |= PRESENT | LISTED;
            view.files.insert(id, node);
            if id >= nodes.len() {
                view.flags[id] |= TOGGLED;
                let next = nodes.partition_point(|n| n.path < node.path);
                view.order.insert(id, (next, rank));
                toggled.push(id);
            }
        }
        for path in deleted {
            if let Some(id) = base.graph.node_id(path) {
                view.flags[id] = LISTED | TOGGLED;
                toggled.push(id);
            }
        }
        let supplied = resolve_edges(&overlay.structural, |p| {
            view.id(p).filter(|&id| view.has(id, PRESENT))
        })?;
        if let Some(&(u, v, _)) = supplied
            .iter()
            .find(|&&(u, v, _)| !view.has(u, LISTED) && !view.has(v, LISTED))
        {
            return Err(BloomError(format!(
                "overlay edge has no endpoint in the overlay's files: {:?} -> {:?}",
                nodes[u].path, nodes[v].path
            )));
        }
        let mut shifts: IdMap<[isize; 2]> = IdMap::default();
        view.relink(supplied, &toggled, &mut shifts);
        view.update_history(&toggled, &mut shifts);
        for (id, shift) in shifts {
            if shift != [0; 2] && view.has(id, PRESENT) {
                let mut damping = base.damping.get(id).copied().unwrap_or([damp(0); 2]);
                for layer in 0..2 {
                    if shift[layer] != 0 {
                        let degree = base.indegree.get(id).map_or(0, |d| d[layer]);
                        damping[layer] = damp(degree.saturating_add_signed(shift[layer]));
                    }
                }
                view.damping.insert(id, damping);
                view.flags[id] |= COLUMN;
            }
        }

        for row in view.changes.chunk_by(|a, b| a.from == b.from) {
            let u = row[0].from;
            let bound = row.iter().map(|c| c.new).sum::<f64>()
                + base.link_sums.get(u).copied().unwrap_or(0.0);
            if view.has(u, PRESENT) && !bound.is_finite() {
                view.row(u)?;
            }
        }
        Ok(view)
    }

    fn id(&self, path: &str) -> Option<usize> {
        self.base
            .graph
            .node_id(path)
            .or_else(|| self.base.history_ids.get(path).copied())
            .or_else(|| self.new_ids.get(path).copied())
    }

    fn has(&self, id: usize, flag: u8) -> bool {
        self.flags[id] & flag != 0
    }

    fn relink(
        &mut self,
        supplied: Vec<RawEdge>,
        toggled: &[usize],
        shifts: &mut IdMap<[isize; 2]>,
    ) {
        let base = self.base;
        let base_len = base.graph.nodes.len();
        let mut changes = Vec::new();

        let deleted = toggled.iter().copied().filter(|&id| id < base_len);
        let modified = self.files.keys().copied().filter(|&id| id < base_len);
        let remove = |from, to, old| Change {
            from,
            to,
            old,
            new: 0.0,
        };
        for id in deleted.chain(modified) {
            changes.extend(base.links[id].iter().map(|&(v, w)| remove(id, v, w)));
            changes.extend(base.links_in[id].iter().map(|&(u, w)| remove(u, id, w)));
        }
        let add = |from, to, new| Change {
            from,
            to,
            old: 0.0,
            new,
        };
        changes.extend(supplied.into_iter().map(|(u, v, w)| add(u, v, w)));

        changes.sort_by_key(|c| (c.from, c.to));
        changes.dedup_by(|next, kept| {
            let same = (next.from, next.to) == (kept.from, kept.to);
            if same {
                kept.old = kept.old.max(next.old);
                kept.new = kept.new.max(next.new);
            }
            same
        });
        changes.retain(|c| c.old != c.new);
        for c in &changes {
            self.flags[c.from] |= ROW;
            if c.old == 0.0 {
                shifts.entry(c.to).or_default()[0] += 1;
            } else if c.new == 0.0 {
                shifts.entry(c.to).or_default()[0] -= 1;
            }
        }
        self.changes = changes;
    }

    fn update_history(&mut self, toggled: &[usize], shifts: &mut IdMap<[isize; 2]>) {
        let base = self.base;
        let base_len = base.graph.nodes.len();
        for &id in toggled.iter().filter(|&&id| id < base.history.len()) {
            self.flags[id] |= ROW;
            let shift = if self.has(id, PRESENT) { 1 } else { -1 };
            for &u in &base.history_in[id] {
                if u < base_len && !self.has(u, TOGGLED) {
                    self.flags[u] |= ROW;
                    shifts.entry(id).or_default()[1] += shift;
                }
            }
            for &(v, _) in &base.history[id] {
                let before = id < base_len && v < base_len;
                let after = self.has(id, PRESENT) && self.has(v, PRESENT);
                if before != after {
                    shifts.entry(v).or_default()[1] += if after { 1 } else { -1 };
                }
            }
        }
    }
}

impl Topology for OverlayView<'_> {
    fn size(&self) -> usize {
        self.flags.len()
    }

    fn order(&self, id: usize) -> Order {
        if id < self.base.graph.nodes.len() {
            base_order(id)
        } else {
            self.order[&id]
        }
    }

    fn node(&self, id: usize) -> &Node {
        if self.has(id, LISTED) {
            self.files[&id]
        } else {
            &self.base.graph.nodes[id]
        }
    }

    fn resolve(&self, kind: SeedKind, value: &str) -> Option<Cow<'_, [usize]>> {
        let ids: Vec<_> = match kind {
            SeedKind::File => self
                .id(value)
                .filter(|&id| self.has(id, PRESENT))
                .into_iter()
                .collect(),
            SeedKind::Symbol => return None,
        };
        (!ids.is_empty()).then_some(Cow::Owned(ids))
    }

    fn row(&self, u: usize) -> Result<Cow<'_, [Edge]>, BloomError> {
        let base = self.base;
        if let Some(row) = base.graph.outgoing.get(u).filter(|_| !self.has(u, ROW)) {
            let mut row = Cow::Borrowed(row.as_slice());
            for i in 0..row.len() {
                let to = row[i].to;
                if self.has(to, COLUMN) {
                    let shares = base.shares[u][i];
                    row.to_mut()[i] = Edge::new(to, shares, self.damping[&to], base.fusion)?;
                }
            }
            return Ok(row);
        }
        let start = self.changes.partition_point(|c| c.from < u);
        let len = self.changes[start..].partition_point(|c| c.from == u);
        let changes = &self.changes[start..start + len];
        let unchanged = base
            .links
            .get(u)
            .into_iter()
            .flatten()
            .copied()
            .filter(|(v, _)| changes.binary_search_by_key(v, |c| c.to).is_err());
        let changed = changes
            .iter()
            .filter(|c| c.new > 0.0)
            .map(|c| (c.to, c.new));
        let mut entries: Vec<_> = unchanged
            .chain(changed)
            .map(|(v, w)| RawEntry::new(self.order(v), v, 0, w))
            .collect();
        if let Some(row) = base.history.get(u) {
            entries.extend(
                row.iter()
                    .copied()
                    .filter(|&(v, _)| self.has(v, PRESENT))
                    .map(|(v, w)| RawEntry::new(self.order(v), v, 1, w)),
            );
        }
        fuse(entries, base.fusion, |v| {
            if self.has(v, COLUMN) {
                self.damping[&v]
            } else {
                base.damping[v]
            }
        })
        .map(|(row, _)| Cow::Owned(row))
    }
}
