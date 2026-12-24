use crate::bloom::graph::{
    damp, fuse, index_paths, merge_strongest, rank, resolve_edges, sort_nodes, Edge, IdMap, Order,
    PreparedGraph, RawEdge, RawEntry, Shares, Topology,
};
use crate::bloom::lexical::{names, pair_weight, tested_paths, Kind, Lexicon};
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

const COCHANGE: usize = 0;
const LEARNED: usize = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BaseInputs<'a> {
    nodes: Cow<'a, [Node]>,
    structural: Cow<'a, [RawEdge]>,

    history_paths: Cow<'a, [String]>,
    history: Cow<'a, [Rows; 2]>,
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
    lexicon: Lexicon,

    links: Rows,
    links_in: Rows,
    link_sums: Vec<f64>,
    history_paths: Vec<String>,
    history_ids: HashMap<String, usize>,

    history: [Rows; 2],
    history_in: [Vec<Vec<usize>>; 2],
    max_degree: usize,
    indegree: Vec<[usize; 3]>,
    damping: Vec<[f64; 3]>,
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
        let path = |id: usize| match nodes.get(id) {
            Some(node) => &node.path,
            None => &self.history_paths[id - nodes.len()],
        };
        for (layer, rows) in self.history.iter().enumerate() {
            if rows.len() != universe {
                return invalid("history rows");
            }
            let mut last_row = vec![usize::MAX; universe];
            for (u, row) in rows.iter().enumerate() {
                if layer == COCHANGE && row.len() > self.max_degree {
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

                if layer == LEARNED
                    && row.windows(2).any(|w| {
                        w[0].1 < w[1].1 || (w[0].1 == w[1].1 && path(w[0].0) < path(w[1].0))
                    })
                {
                    return invalid("history order");
                }
            }
        }
        let mix = [
            self.fusion.structural,
            self.fusion.cochange,
            self.fusion.learned,
        ];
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

        let lexicon = Lexicon::new(&nodes);
        let mut merged = lexicon.edges(&nodes, &index_paths(&nodes));
        merged.extend_from_slice(&structural);
        merge_strongest(&mut merged);
        let mut links = vec![Vec::new(); n];
        let mut links_in = vec![Vec::new(); n];
        let mut link_sums = vec![0.0; n];
        let mut indegree = vec![[0; 3]; n];
        for (u, v, w) in merged {
            links[u].push((v, w));
            links_in[v].push((u, w));
            link_sums[u] += w;
            indegree[v][0] += 1;
        }
        let mut history_in = [
            vec![Vec::new(); history[0].len()],
            vec![Vec::new(); history[1].len()],
        ];
        for (layer, rows) in history.iter().enumerate() {
            for (u, row) in rows.iter().enumerate() {
                for &(v, _) in row {
                    history_in[layer][v].push(u);
                }
                if u < n {
                    for (v, _) in selected(layer, row, input.max_degree, |v| v < n) {
                        indegree[v][layer + 1] += 1;
                    }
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
            for (layer, rows) in history.iter().enumerate() {
                entries.extend(
                    selected(layer, &rows[u], input.max_degree, |v| v < n)
                        .map(|(v, w)| RawEntry::new(base_order(v), v, layer + 1, w)),
                );
            }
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
            lexicon,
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

fn degree_cap(layer: usize, max_degree: usize) -> usize {
    if layer == LEARNED {
        max_degree
    } else {
        usize::MAX
    }
}

fn selected<'a>(
    layer: usize,
    row: &'a [(usize, f64)],
    max_degree: usize,
    present: impl Fn(usize) -> bool + 'a,
) -> impl Iterator<Item = (usize, f64)> + 'a {
    row.iter()
        .copied()
        .filter(move |&(v, _)| present(v))
        .take(degree_cap(layer, max_degree))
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
        let candidates: [Vec<_>; 2] = [
            replay.cochange_rows().collect(),
            replay.learned_rows().collect(),
        ];
        let mut ids = index_paths(&nodes);
        let mut history_paths = BTreeSet::new();
        for (u, row) in candidates.iter().flatten() {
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
        let history = candidates.map(|candidates| {
            let mut rows = vec![Vec::new(); ids.len()];
            for (u, row) in candidates {
                rows[ids[u]] = row
                    .into_iter()
                    .filter(|&(_, w)| w != 0.0)
                    .map(|(v, w)| (ids[v], w))
                    .collect();
            }
            rows
        });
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
        let outgoing = self.links[id].iter().map(|&(v, _)| (id, v));
        let incoming = self.links_in[id].iter().map(|&(u, _)| (u, id));
        outgoing
            .chain(incoming)
            .filter_map(|(u, v)| {
                let w = self.supplied_weight(u, v);
                (w > 0.0).then(|| WeightedEdge::new(&nodes[u].path, &nodes[v].path, w))
            })
            .collect()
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
    ) -> Result<Ranking, BloomError> {
        let view = OverlayView::new(self, overlay)?;
        let (files, crates) = rank(&view, seeds, cfg)?;
        Ok(self.graph.ranking(files, crates))
    }

    fn supplied_weight(&self, u: usize, v: usize) -> f64 {
        self.structural
            .binary_search_by_key(&(u, v), |&(u, v, _)| (u, v))
            .map_or(0.0, |i| self.structural[i].2)
    }

    fn link_weight(&self, u: usize, v: usize) -> f64 {
        self.links[u]
            .binary_search_by_key(&v, |&(v, _)| v)
            .map_or(0.0, |i| self.links[u][i].1)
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

struct Regrouped {
    ids: HashMap<(Kind, String), usize>,
    kinds: Vec<Kind>,

    listed: IdMap<(usize, Vec<usize>)>,
}

impl Regrouped {
    fn size(&self, lexicon: &Lexicon, group: usize) -> (Kind, usize) {
        let base = lexicon.groups.get(group);
        let kind = base.map_or_else(|| self.kinds[group - lexicon.groups.len()], |g| g.kind);
        let size = base.map_or(0, |g| g.members.len());
        match self.listed.get(&group) {
            Some((before, after)) => (kind, size - before + after.len()),
            None => (kind, size),
        }
    }
}

struct OverlayView<'a> {
    base: &'a BaseGraph,
    flags: Vec<u8>,
    files: IdMap<&'a Node>,
    new_ids: HashMap<&'a str, usize>,
    order: IdMap<Order>,

    changes: Vec<Change>,
    damping: IdMap<[f64; 3]>,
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
        let mut shifts: IdMap<[isize; 3]> = IdMap::default();
        view.relink(supplied, &toggled, &mut shifts);
        for layer in [COCHANGE, LEARNED] {
            view.reselect(layer, &toggled, &mut shifts);
        }
        for (id, shift) in shifts {
            if shift != [0; 3] && view.has(id, PRESENT) {
                let mut damping = base.damping.get(id).copied().unwrap_or([damp(0); 3]);
                for layer in 0..3 {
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
        shifts: &mut IdMap<[isize; 3]>,
    ) {
        let base = self.base;
        let lexicon = &base.lexicon;
        let base_len = base.graph.nodes.len();
        let mut changes = Vec::new();

        let deleted = toggled.iter().copied().filter(|&id| id < base_len);
        let modified = self.files.keys().copied().filter(|&id| id < base_len);
        let superseded: Vec<_> = deleted.chain(modified).collect();
        let remove = |from, to, old| Change {
            from,
            to,
            old,
            new: 0.0,
        };
        for &id in &superseded {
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

        let mut regrouped = Regrouped {
            ids: HashMap::new(),
            kinds: Vec::new(),
            listed: IdMap::default(),
        };
        for &id in &superseded {
            for &group in &lexicon.memberships[id] {
                regrouped.listed.entry(group).or_default().0 += 1;
            }
        }
        let mut memberships: IdMap<Vec<usize>> = IdMap::default();
        for (&id, node) in &self.files {
            let mut membership = Vec::new();
            for name in names(node) {
                let group = lexicon.id(&name).unwrap_or_else(|| {
                    let kind = name.0;
                    let next = lexicon.groups.len() + regrouped.kinds.len();
                    let group = *regrouped.ids.entry(name).or_insert(next);
                    if group == next {
                        regrouped.kinds.push(kind);
                    }
                    group
                });
                regrouped.listed.entry(group).or_default().1.push(id);
                membership.push(group);
            }
            membership.sort_unstable();
            memberships.insert(id, membership);
        }
        let lexical = |a: usize, b: usize| {
            let groups = |id: usize| match memberships.get(&id) {
                Some(groups) => groups.as_slice(),
                None => &lexicon.memberships[id],
            };
            pair_weight((self.node(a), groups(a)), (self.node(b), groups(b)), |g| {
                regrouped.size(lexicon, g)
            })
        };

        let mut members: IdMap<Vec<usize>> = IdMap::default();
        let mut reweighted = Vec::new();
        for (&group, (_, after)) in &regrouped.listed {
            let (kind, size) = regrouped.size(lexicon, group);
            let before = lexicon.groups.get(group).map_or(&[][..], |g| &g.members);
            let resized = size != before.len() && kind.links(before.len());
            if !resized && !kind.links(size) {
                continue;
            }
            let mut current: Vec<_> = before
                .iter()
                .copied()
                .filter(|&id| !self.has(id, LISTED))
                .collect();
            if size != before.len() {
                for (i, &a) in current.iter().enumerate() {
                    reweighted.extend(current[i + 1..].iter().map(|&b| (a, b)));
                }
            }
            if kind.links(size) {
                current.extend(after);
                members.insert(group, current);
            }
        }
        reweighted.sort_unstable();
        reweighted.dedup();
        for (a, b) in reweighted {
            let lexical = lexical(a, b);
            for (from, to) in [(a, b), (b, a)] {
                changes.push(Change {
                    from,
                    to,
                    old: base.link_weight(from, to),
                    new: lexical.max(base.supplied_weight(from, to)),
                });
            }
        }
        for (&id, node) in &self.files {
            let mut partners: Vec<_> = memberships[&id]
                .iter()
                .filter_map(|group| members.get(group))
                .flatten()
                .copied()
                .collect();
            partners.extend(
                tested_paths(&node.path)
                    .0
                    .iter()
                    .filter_map(|p| self.id(p))
                    .filter(|&id| self.has(id, PRESENT)),
            );
            partners.extend(
                lexicon
                    .tests
                    .get(&node.path)
                    .into_iter()
                    .flatten()
                    .copied()
                    .filter(|&id| self.has(id, PRESENT)),
            );
            partners.sort_unstable();
            partners.dedup();
            for other in partners.into_iter().filter(|&other| other != id) {
                let weight = lexical(id, other);
                changes.extend([add(id, other, weight), add(other, id, weight)]);
            }
        }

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

    fn reselect(&mut self, layer: usize, toggled: &[usize], shifts: &mut IdMap<[isize; 3]>) {
        let base = self.base;
        let base_len = base.graph.nodes.len();
        let rows = &base.history[layer];
        let cap = degree_cap(layer, base.max_degree);
        let mut rescan = Vec::new();
        for &id in toggled.iter().filter(|&&id| id < rows.len()) {
            rescan.push(id);
            for &u in &base.history_in[layer][id] {
                if u >= base_len || self.has(u, TOGGLED) {
                    continue;
                }
                self.flags[u] |= ROW;
                if rows[u].len() > cap {
                    rescan.push(u);
                } else {
                    let shift = if self.has(id, PRESENT) { 1 } else { -1 };
                    shifts.entry(id).or_default()[layer + 1] += shift;
                }
            }
        }
        rescan.sort_unstable();
        rescan.dedup();
        for u in rescan {
            self.flags[u] |= ROW;
            let (was, is) = (u < base_len, self.has(u, PRESENT));
            let (mut old, mut new) = (0, 0);
            for &(v, _) in &rows[u] {
                let before = was && v < base_len && old < cap;
                let after = is && self.has(v, PRESENT) && new < cap;
                old += usize::from(before);
                new += usize::from(after);
                if before != after {
                    shifts.entry(v).or_default()[layer + 1] += if after { 1 } else { -1 };
                }
                if (!was || old >= cap) && (!is || new >= cap) {
                    break;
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
            #[cfg(not(test))]
            SeedKind::Symbol => return None,
            #[cfg(test)]
            SeedKind::Crate | SeedKind::Symbol => {
                let listed = self.files.iter().filter(|(_, n)| match kind {
                    SeedKind::Crate => n.crate_name.as_deref() == Some(value),
                    _ => n.symbols.iter().any(|s| s == value),
                });
                let kept = self.base.graph.resolve(kind, value).unwrap_or_default();
                kept.iter()
                    .copied()
                    .filter(|&id| !self.has(id, LISTED))
                    .chain(listed.map(|(&id, _)| id))
                    .collect()
            }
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
        for (layer, rows) in base.history.iter().enumerate() {
            if let Some(row) = rows.get(u) {
                entries.extend(
                    selected(layer, row, base.max_degree, |v| self.has(v, PRESENT))
                        .map(|(v, w)| RawEntry::new(self.order(v), v, layer + 1, w)),
                );
            }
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
