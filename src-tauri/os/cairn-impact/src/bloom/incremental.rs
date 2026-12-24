use super::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const DAY: i64 = 86400;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn sample(&mut self, items: &[String], max: usize) -> Vec<String> {
        let mut picked: Vec<_> = (0..self.below(max + 1))
            .map(|_| items[self.below(items.len())].clone())
            .collect();
        picked.sort();
        picked.dedup();
        picked
    }
}

fn event(commit: &str, timestamp: i64, touched: &[&str]) -> HistoryEvent {
    HistoryEvent {
        commit: commit.into(),
        timestamp,
        touched: touched.iter().map(|p| (*p).into()).collect(),
        renames: vec![],
        observations: Observations::default(),
    }
}

fn rename(from: &str, to: &str) -> Rename {
    Rename {
        from: from.into(),
        to: to.into(),
    }
}

fn node(path: &str, exported: &[&str]) -> Node {
    let names: Vec<String> = exported.iter().map(|s| (*s).into()).collect();
    Node {
        path: path.into(),
        crate_name: Some("one".into()),
        symbols: names.clone(),
        exported_symbols: names,
    }
}

fn seed(kind: SeedKind, value: &str) -> Seed {
    Seed {
        kind,
        value: value.into(),
        weight: 1.0,
    }
}

fn random_history(rng: &mut Rng, paths: &[String], len: usize) -> Vec<HistoryEvent> {
    let mut day = 100;
    (0..len)
        .map(|i| {
            day += rng.below(4) as i64;
            let backdate = if rng.chance(15) { rng.below(30) } else { 0 };
            let mut e = event(&format!("c{i}"), (day - backdate as i64) * DAY, &[]);
            e.touched = rng.sample(paths, 7);
            if rng.chance(15) {
                let ends = rng.sample(paths, 4);
                e.renames = ends
                    .chunks(2)
                    .filter(|pair| pair.len() == 2)
                    .map(|pair| rename(&pair[0], &pair[1]))
                    .collect();
            }
            if rng.chance(50) {
                e.observations.plan_seeds = Some(rng.sample(paths, 3));
            }
            if rng.chance(50) {
                e.observations.issue_seeds = Some(rng.sample(paths, 3));
            }
            if rng.chance(50) {
                let from = rng.sample(paths, 5);
                let to = rng.sample(paths, 5);
                e.observations.false_alarm_pairs = Some(from.into_iter().zip(to).collect());
            }
            e
        })
        .collect()
}

fn roundtrip<T: serde::Serialize + serde::de::DeserializeOwned>(value: &T) -> T {
    serde_json::from_str(&serde_json::to_string(value).unwrap()).unwrap()
}

fn observable(state: &Replay, paths: &[String]) -> String {
    let set: BTreeSet<_> = paths.iter().map(String::as_str).collect();
    serde_json::to_string(&(
        state.cutoff,
        &state.causal_tip,
        &state.coverage,
        state.raw_layers(&set),
    ))
    .unwrap()
}

#[test]
fn advancing_equals_fresh_replay() {
    let paths: Vec<String> = (0..12).map(|i| format!("src/p{i}.rs")).collect();
    let configs = [
        ReplayConfig::default(),
        ReplayConfig {
            decay: 0.9,
            min_learned_weight: 0.0,
            min_probability: 0.0,
            max_degree: 3,
            ..ReplayConfig::default()
        },
        ReplayConfig {
            half_life_days: 0.005,
            ..ReplayConfig::default()
        },
    ];
    let (mut slid, mut withheld) = (0, 0);
    for case in 0..90 {
        let mut rng = Rng(case);
        let cfg = &configs[case as usize % configs.len()];
        let events = random_history(&mut rng, &paths, 60);
        let since_days = [0, 10, 40, 1000][rng.below(4)];
        let mut supplied = rng.below(events.len());
        let mut cutoff = (100 + rng.below(60) as i64) * DAY;
        let mut state = replay(&events[..supplied], cutoff, since_days, cfg).unwrap();
        while supplied < events.len() {
            let next = (supplied + rng.below(20)).min(events.len());
            cutoff += rng.below(25) as i64 * DAY;
            if rng.chance(40) {
                state = roundtrip(&state);
            }
            let before = state.coverage.events;
            state.advance(&events[supplied..next], cutoff).unwrap();
            supplied = next;
            let fresh = replay(&events[..supplied], cutoff, since_days, cfg).unwrap();
            assert_eq!(
                observable(&state, &paths),
                observable(&fresh, &paths),
                "case {case}"
            );
            slid += usize::from(state.coverage.events < before);
            withheld += usize::from(!state.withheld().is_empty());
        }
    }
    assert!(slid > 20 && withheld > 20, "{slid} {withheld}");
}

#[test]
fn events_excluded_earlier_land_when_the_cutoff_passes_them() {
    let events = [
        event("a", DAY, &["x", "y"]),
        event("late", 5 * DAY, &["x", "z"]),
        event("backdated", 2 * DAY, &["y", "z"]),
    ];
    let mut state = replay(&events, 3 * DAY, 30, &ReplayConfig::default()).unwrap();
    assert_eq!(state.causal_tip.as_deref(), Some("a"));
    assert_eq!(state.withheld().len(), 2);
    state.advance(&[], 5 * DAY).unwrap();
    assert_eq!(state.causal_tip.as_deref(), Some("a"));
    state.advance(&[], 5 * DAY + 1).unwrap();
    assert_eq!(state.causal_tip.as_deref(), Some("backdated"));
    assert_eq!(state.coverage.events, 3);
}

#[test]
fn rejected_advances_leave_the_replay_unchanged() {
    let mut first = event("a", DAY, &["x", "y"]);
    first.renames.push(rename("w", "x"));
    let mut state = replay(
        &[first, event("old", DAY, &["x"])],
        2 * DAY,
        1,
        &ReplayConfig::default(),
    )
    .unwrap();
    let before = serde_json::to_string(&state).unwrap();
    let renamed = |renames: Vec<Rename>| HistoryEvent {
        renames,
        ..event("new", 9 * DAY, &["x"])
    };
    let good = event("good", 9 * DAY, &["x", "y"]);
    for bad in [
        event("", 9 * DAY, &[]),
        event("a", 9 * DAY, &[]),
        event("good", 9 * DAY, &[]),
        event("new", 9 * DAY, &[""]),
        renamed(vec![rename("x", "x")]),
        renamed(vec![rename("", "x")]),
        renamed(vec![rename("x", "y"), rename("x", "z")]),
        renamed(vec![rename("x", "z"), rename("y", "z")]),
        renamed(vec![rename("x", "y"), rename("y", "z")]),
    ] {
        assert!(state
            .advance(&[good.clone(), bad.clone()], 10 * DAY)
            .is_err());
        assert_eq!(serde_json::to_string(&state).unwrap(), before, "{bad:?}");
    }
    assert!(state.advance(&[], 2 * DAY - 1).is_err());

    state.advance(&[good], 10 * DAY).unwrap();
    let mut state = roundtrip(&state);
    assert!(state
        .advance(&[event("old", 10 * DAY, &[])], 11 * DAY)
        .is_err());
}

fn assert_rejects<T: serde::de::DeserializeOwned>(good: &Value, edits: &[(&str, Value)]) {
    assert!(serde_json::from_value::<T>(good.clone()).is_ok());
    for (pointer, value) in edits {
        let mut bad = good.clone();
        *bad.pointer_mut(pointer).expect(pointer) = value.clone();
        assert!(
            serde_json::from_value::<T>(bad).is_err(),
            "{pointer} = {value}"
        );
    }
}

#[test]
fn corrupted_replays_are_rejected() {
    let events = [
        event("a", 5 * DAY, &["x", "y"]),
        event("b", 6 * DAY, &["x", "y"]),
        event("c", 9 * DAY, &["x"]),
    ];
    let state = replay(&events, 8 * DAY, 4, &ReplayConfig::default()).unwrap();
    assert_rejects::<Replay>(
        &serde_json::to_value(&state).unwrap(),
        &[
            ("/cutoff", json!(6 * DAY)),
            ("/cutoff", json!(10 * DAY)),
            ("/causal_tip", json!("missing")),
            ("/causal_tip", Value::Null),
            ("/commits", json!(["b"])),
            ("/commits", json!(["", "a", "b"])),
            ("/config/half_life_days", json!(0.0)),
            ("/config/decay", json!(1.0)),
            ("/config/alpha", Value::Null),
            ("/window/0/timestamp", json!(0)),
            ("/window/1/commit", json!("a")),
            ("/window/0/touched", json!([""])),
            ("/window/0/renames", json!([{"from": "x", "to": "x"}])),
        ],
    );
}

#[derive(Clone)]
struct Tree {
    nodes: BTreeMap<String, Node>,
    edges: BTreeMap<(String, String), f64>,
}

impl Tree {
    fn nodes(&self) -> Vec<Node> {
        self.nodes.values().cloned().collect()
    }

    fn edges(&self) -> Vec<WeightedEdge> {
        self.edges
            .iter()
            .map(|((a, b), w)| WeightedEdge::new(a, b, *w))
            .collect()
    }

    fn graph(&self, replay: &Replay) -> Graph {
        Graph::build(self.nodes(), self.edges(), replay, Fusion::default()).unwrap()
    }

    fn base(&self, replay: &Replay) -> BaseGraph {
        BaseGraph::build(self.nodes(), self.edges(), replay, Fusion::default()).unwrap()
    }
}

fn path_pool() -> Vec<String> {
    let mut pool = Vec::new();
    for dir in ["a", "a/tests", "b", "b/deep", "b/deep/tests"] {
        for file in [
            "mod.rs",
            "tests.rs",
            "parser.rs",
            "graph_index.rs",
            "parser.ts",
            "parser.test.ts",
            "parser.spec.js",
            "GraphIndex.tsx",
            "GraphIndex.stories.tsx",
            "notes.md",
        ] {
            pool.push(format!("{dir}/{file}"));
        }
    }
    pool.extend(["a.rs".into(), "b/deep.rs".into(), "mod.rs".into()]);
    pool
}

fn random_node(rng: &mut Rng, path: &str) -> Node {
    let symbols: Vec<String> = [
        "parseTree",
        "parse_tree",
        "load_index",
        "tiny",
        "RenderAll",
        "fold_rows",
    ]
    .into_iter()
    .filter(|_| rng.chance(25))
    .map(Into::into)
    .collect();
    Node {
        path: path.into(),
        crate_name: [None, Some("one".into()), Some("two".into())][rng.below(3)].clone(),
        exported_symbols: symbols.iter().filter(|_| rng.chance(80)).cloned().collect(),
        symbols,
    }
}

fn random_edge(rng: &mut Rng, tree: &mut Tree, from: Option<&String>) {
    let paths: Vec<_> = tree.nodes.keys().cloned().collect();
    let mut ends = [
        from.unwrap_or(&paths[rng.below(paths.len())]).clone(),
        paths[rng.below(paths.len())].clone(),
    ];
    if rng.chance(50) {
        ends.swap(0, 1);
    }
    let [a, b] = ends;
    tree.edges
        .insert((a, b), [0.0, 0.3, 1.2, 1.5, 2.0][rng.below(5)]);
}

fn random_tree(rng: &mut Rng, pool: &[String]) -> Tree {
    let density = 20 + rng.below(70);
    let mut tree = Tree {
        nodes: BTreeMap::new(),
        edges: BTreeMap::new(),
    };
    for path in pool {
        if tree.nodes.is_empty() || rng.chance(density) {
            tree.nodes.insert(path.clone(), random_node(rng, path));
        }
    }
    for _ in 0..rng.below(80) {
        random_edge(rng, &mut tree, None);
    }
    tree
}

fn random_change(rng: &mut Rng, tree: &Tree, pool: &[String]) -> (Tree, BranchOverlay) {
    let mut changed = tree.clone();
    let mut listed = BTreeSet::new();
    let mut deleted = Vec::new();
    for path in rng.sample(pool, 8) {
        if tree.nodes.contains_key(&path) && rng.chance(40) {
            if changed.nodes.len() > 1 {
                changed.nodes.remove(&path);
                deleted.push(path);
            }
        } else {
            if !tree.nodes.contains_key(&path) || rng.chance(70) {
                changed.nodes.insert(path.clone(), random_node(rng, &path));
            }
            listed.insert(path);
        }
    }
    let nodes = &changed.nodes;
    changed.edges.retain(|(a, b), _| {
        let touched = listed.contains(a) || listed.contains(b);
        nodes.contains_key(a) && nodes.contains_key(b) && !(touched && rng.chance(40))
    });
    for path in &listed {
        for _ in 0..rng.below(4) {
            random_edge(rng, &mut changed, Some(path));
        }
    }
    let mut structural = changed.edges();
    structural.retain(|e| listed.contains(&e.from) || listed.contains(&e.to));
    let mut files: Vec<_> = listed.iter().map(|p| changed.nodes[p].clone()).collect();
    files.reverse();
    let overlay = BranchOverlay {
        files,
        deleted,
        structural,
    };
    (changed, overlay)
}

fn random_seeds(rng: &mut Rng, pool: &[String], overlay: &BranchOverlay) -> Vec<Seed> {
    (0..1 + rng.below(3))
        .map(|_| {
            let (kind, value) = match rng.below(5) {
                0 => (SeedKind::Crate, ["one", "two"][rng.below(2)]),
                1 => (SeedKind::Symbol, ["parseTree", "fold_rows"][rng.below(2)]),
                2 | 3 if !overlay.files.is_empty() => {
                    let file = &overlay.files[rng.below(overlay.files.len())];
                    (SeedKind::File, file.path.as_str())
                }
                _ => (SeedKind::File, pool[rng.below(pool.len())].as_str()),
            };
            Seed {
                weight: [0.0, 0.7, 1.0][rng.below(3)],
                ..seed(kind, value)
            }
        })
        .collect()
}

fn outcome(result: Result<Ranking, BloomError>) -> Result<String, BloomError> {
    result.map(|ranking| export::json(&ranking).unwrap())
}

#[test]
fn overlay_queries_equal_full_builds() {
    let pool = path_pool();
    let (mut ranked, mut advanced) = (0, 0);
    for case in 0..300 {
        let mut rng = Rng(case);
        let events = random_history(&mut rng, &pool, 60);
        let cfg = ReplayConfig {
            max_degree: [0, 2, 5, 60][rng.below(4)],
            ..ReplayConfig::default()
        };
        let mut state = replay(&events[..40], 190 * DAY, 180, &cfg).unwrap();
        let tree = random_tree(&mut rng, &pool);
        let mut base = tree.base(&state);
        if rng.chance(30) {
            base = roundtrip(&base);
        }
        let query = QueryConfig {
            top_k: [3, 100][rng.below(2)],
            ..QueryConfig::default()
        };

        let plain = tree.graph(&state);
        let (changed, overlay) = random_change(&mut rng, &tree, &pool);
        let fresh = changed.graph(&state);
        for _ in 0..4 {
            let seeds = random_seeds(&mut rng, &pool, &overlay);
            let expected = outcome(plain.query(&seeds, query));
            let unchanged = base.query_with_overlay(&BranchOverlay::default(), &seeds, query);
            assert_eq!(outcome(base.query(&seeds, query)), expected, "case {case}");
            assert_eq!(outcome(unchanged), expected, "case {case}");

            let expected = outcome(fresh.query(&seeds, query));
            let actual = base.query_with_overlay(&overlay, &seeds, query);
            ranked += usize::from(actual.as_ref().is_ok_and(|r| r.files.len() > 2));
            assert_eq!(outcome(actual), expected, "case {case} {overlay:?}");
        }

        state.advance(&events[40..], 230 * DAY).unwrap();
        base.advance(&overlay, &state).unwrap();
        assert_eq!(
            serde_json::to_string(&base).unwrap(),
            serde_json::to_string(&changed.base(&state)).unwrap(),
            "case {case}"
        );
        let seeds = random_seeds(&mut rng, &pool, &overlay);
        let actual = outcome(base.query(&seeds, query));
        advanced += usize::from(actual.is_ok());
        assert_eq!(
            actual,
            outcome(changed.graph(&state).query(&seeds, query)),
            "case {case}"
        );
    }
    assert!(ranked > 200 && advanced > 60, "{ranked} {advanced}");
}

fn empty_replay() -> Replay {
    replay(&[], DAY, 180, &ReplayConfig::default()).unwrap()
}

#[test]
fn group_limits_apply_to_the_changed_tree() {
    let state = empty_replay();
    let shared = |i: usize| node(&format!("d{i}/file{i}.md"), &["shared_name"]);
    let base = |n: usize| {
        BaseGraph::build(
            (0..n).map(shared).collect(),
            vec![],
            &state,
            Fusion::default(),
        )
        .unwrap()
    };
    let hits = |base: &BaseGraph, overlay: &BranchOverlay| {
        base.query_with_overlay(
            overlay,
            &[seed(SeedKind::File, "d0/file0.md")],
            QueryConfig::default(),
        )
        .unwrap()
        .files
        .len()
    };
    let add = |i| BranchOverlay {
        files: vec![shared(i)],
        ..BranchOverlay::default()
    };
    let delete = BranchOverlay {
        deleted: vec!["d1/file1.md".into()],
        ..BranchOverlay::default()
    };
    assert_eq!(hits(&base(7), &add(7)), 7);
    assert_eq!(hits(&base(8), &add(8)), 0);
    assert_eq!(hits(&base(9), &delete), 7);
    assert_eq!(hits(&base(2), &delete), 0);
}

#[test]
fn deleted_files_disappear_and_added_files_recover_history() {
    let events = [event("a", DAY, &["kept.md", "gone.md", "new.md"])];
    let state = replay(&events, 2 * DAY, 30, &ReplayConfig::default()).unwrap();
    let base = BaseGraph::build(
        vec![node("gone.md", &[]), node("kept.md", &[])],
        vec![WeightedEdge::new("kept.md", "gone.md", 1.0)],
        &state,
        Fusion::default(),
    )
    .unwrap();
    let overlay = BranchOverlay {
        files: vec![node("new.md", &["fresh_symbol"])],
        deleted: vec!["gone.md".into(), "never_existed.md".into()],
        structural: vec![],
    };
    let cfg = QueryConfig::default();
    let ranking = base
        .query_with_overlay(&overlay, &[seed(SeedKind::Symbol, "fresh_symbol")], cfg)
        .unwrap();
    assert_eq!(ranking.files.len(), 1);
    assert_eq!(ranking.files[0].path, "kept.md");
    let gone = [seed(SeedKind::File, "gone.md")];
    assert!(base.query(&gone, cfg).is_ok());
    assert!(base.query_with_overlay(&overlay, &gone, cfg).is_err());
}

#[test]
fn invalid_overlays_are_rejected() {
    let state = empty_replay();
    let mut base = BaseGraph::build(
        vec![node("a", &[]), node("b", &[]), node("c", &[])],
        vec![
            WeightedEdge::new("a", "b", 1.0),
            WeightedEdge::new("a", "b", 2.0),
            WeightedEdge::new("c", "a", 3.0),
            WeightedEdge::new("b", "c", 4.0),
        ],
        &state,
        Fusion::default(),
    )
    .unwrap();
    let edges: Vec<_> = base
        .structural_edges("a")
        .into_iter()
        .map(|e| (e.from, e.to, e.weight))
        .collect();
    assert_eq!(
        edges,
        [("a".into(), "b".into(), 2.0), ("c".into(), "a".into(), 3.0)]
    );
    assert!(base.structural_edges("missing").is_empty());

    let overlay = |files: &[&str], deleted: &[&str], edges: &[(&str, &str, f64)]| BranchOverlay {
        files: files.iter().map(|p| node(p, &[])).collect(),
        deleted: deleted.iter().map(|p| (*p).into()).collect(),
        structural: edges
            .iter()
            .map(|(a, b, w)| WeightedEdge::new(a, b, *w))
            .collect(),
    };
    let before = serde_json::to_string(&base).unwrap();
    for bad in [
        overlay(&[""], &[], &[]),
        overlay(&[], &[""], &[]),
        overlay(&["a", "a"], &[], &[]),
        overlay(&["a"], &["a"], &[]),
        overlay(&["a"], &[], &[("b", "c", 1.0)]),
        overlay(&["a"], &["b"], &[("a", "b", 1.0)]),
        overlay(&["a"], &[], &[("a", "missing", 1.0)]),
        overlay(&["a"], &[], &[("a", "b", -1.0)]),
        overlay(&["a"], &[], &[("a", "b", f64::NAN)]),
        overlay(&["a"], &[], &[("a", "b", 1e308), ("a", "c", 1e308)]),
    ] {
        let seeds = [seed(SeedKind::File, "c")];
        let result = base.query_with_overlay(&bad, &seeds, QueryConfig::default());
        assert!(result.is_err(), "{bad:?}");
        assert!(base.advance(&bad, &state).is_err(), "{bad:?}");
        assert_eq!(serde_json::to_string(&base).unwrap(), before);
    }
}

#[test]
fn corrupted_base_graphs_are_rejected() {
    let events = [event("a", DAY, &["a", "b", "x", "y"])];
    let state = replay(&events, 2 * DAY, 30, &ReplayConfig::default()).unwrap();
    let base = BaseGraph::build(
        vec![node("a", &[]), node("b", &[])],
        vec![WeightedEdge::new("a", "b", 1.0)],
        &state,
        Fusion::default(),
    )
    .unwrap();
    assert_rejects::<BaseGraph>(
        &serde_json::to_value(&base).unwrap(),
        &[
            ("/nodes/0/path", json!("b")),
            ("/nodes/0/path", json!("")),
            ("/structural/0/1", json!(2)),
            ("/structural/0/1", json!(0)),
            ("/structural/0/2", json!(-1.0)),
            ("/structural", json!([[0, 1, 1.0], [0, 1, 2.0]])),
            ("/history_paths/0", json!("a")),
            ("/history_paths/0", json!("z")),
            ("/history_paths", json!(["x"])),
            ("/history/0/0/0/0", json!(4)),
            ("/history/0/0/0/0", json!(0)),
            ("/history/0/0/0/1", json!(0.0)),
            ("/history/1/0/0/1", json!(0.0001)),
            ("/history/1/0/1/0", json!(3)),
            ("/max_degree", json!(1)),
            ("/fusion/cochange", json!(-1.0)),
        ],
    );
}
