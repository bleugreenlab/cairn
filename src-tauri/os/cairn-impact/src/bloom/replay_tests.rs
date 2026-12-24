use super::*;
use serde_json::Value;
use std::collections::BTreeSet;

fn event(commit: &str, day: i64, touched: &[&str]) -> HistoryEvent {
    HistoryEvent {
        commit: commit.into(),
        timestamp: day * 86400,
        touched: touched.iter().map(|p| (*p).into()).collect(),
        renames: vec![],
        observations: Observations::default(),
    }
}

fn node(path: &str) -> Node {
    Node {
        path: path.into(),
        crate_name: Some("crate".into()),
        symbols: vec![],
        exported_symbols: vec![],
    }
}

fn close(a: f64, b: &Value) {
    let b = b.as_f64().unwrap();
    assert!((a - b).abs() < 2e-7, "{a} != {b}");
}

#[test]
fn pinned_reference_replay() {
    let mut initial = event("initial", 0, &["old", "b"]);
    initial.observations.plan_seeds = Some(vec!["old".into()]);
    initial.observations.issue_seeds = Some(vec!["b".into()]);
    let mut renamed = event("rename", 45, &["a"]);
    renamed.renames.push(Rename {
        from: "old".into(),
        to: "a".into(),
    });
    let mut later = event("later", 60, &["a", "c"]);
    later.observations.false_alarm_pairs = Some(vec![("a".into(), "b".into())]);
    let events = [
        initial,
        renamed,
        later,
        event("target", 90, &["a", "c"]),
        event("backdated", 89, &["b", "c"]),
    ];
    let state = replay(&events, 90 * 86400, 180, &ReplayConfig::default()).unwrap();
    assert_eq!(state.causal_tip.as_deref(), Some("later"));
    assert_eq!(state.coverage.events, 3);
    assert!(state.coverage.reduced());
    let reference: Value = serde_json::from_str(include_str!("fixtures/reference.json")).unwrap();
    let paths = ["a", "b", "c"];
    let set: BTreeSet<_> = paths.into_iter().collect();
    let (co, learned) = state.raw_layers(&set);
    let structural = vec![
        WeightedEdge::new("a", "b", 2.0),
        WeightedEdge::new("a", "c", 1.0),
        WeightedEdge::new("c", "b", 4.0),
    ];
    let graph = Graph::build(
        paths.into_iter().map(node).collect(),
        structural.clone(),
        &state,
        Fusion::default(),
    )
    .unwrap();
    for (i, u) in paths.iter().enumerate() {
        for (j, v) in paths.iter().enumerate() {
            for (layer, edges) in [
                ("structural", &structural),
                ("cochange", &co),
                ("learned", &learned),
            ] {
                let w = edges
                    .iter()
                    .find(|e| e.from == *u && e.to == *v)
                    .map_or(0.0, |e| e.weight);
                close(w, &reference[layer][i][j]);
            }
            for (w, layer) in graph
                .edge_weights(i, j)
                .unwrap_or_default()
                .into_iter()
                .zip(["structural_fused", "cochange_fused", "learned_fused"])
            {
                close(w, &reference[layer][i][j]);
            }
        }
    }
    let seed = Seed {
        kind: SeedKind::File,
        value: "a".into(),
        weight: 1.0,
    };
    let ranking = graph
        .query(std::slice::from_ref(&seed), QueryConfig::default())
        .unwrap();
    assert_eq!(
        ranking
            .files
            .iter()
            .map(|r| r.path.as_str())
            .collect::<Vec<_>>(),
        ["c", "b"]
    );
    for rank in &ranking.files {
        let i = graph.node_id(&rank.path).unwrap();
        close(rank.score, &reference["scores"][i]);
        close(rank.one_hop, &reference["h1"][i]);
        close(rank.two_hop, &reference["h2"][i]);
        assert!(
            (rank.contributions.iter().map(|c| c.score).sum::<f64>() - rank.score).abs() < 1e-12
        );
    }
    let prefix = replay(&events[..3], 90 * 86400, 180, &ReplayConfig::default()).unwrap();
    let repeated = Graph::build(
        paths.into_iter().rev().map(node).collect(),
        structural,
        &prefix,
        Fusion::default(),
    )
    .unwrap()
    .query(&[seed], QueryConfig::default())
    .unwrap();
    assert_eq!(
        export::json(&ranking).unwrap(),
        export::json(&repeated).unwrap()
    );
}

#[test]
fn missing_observations_and_ties() {
    let strange = "b\"<script>\n";
    let events = [event("base", 0, &["a", strange, "c"])];
    let state = replay(&events, 86400, 2, &ReplayConfig::default()).unwrap();
    let (_, learned) = state.raw_layers(&["a", strange, "c"].into_iter().collect());
    assert!(learned
        .iter()
        .all(|e| (e.weight - (0.35 / 2_f64.sqrt()).ln_1p()).abs() < 1e-12));
    assert!(state.coverage.reduced());
    let graph = Graph::build(
        ["a", strange, "c"].into_iter().map(node).collect(),
        vec![],
        &state,
        Fusion::default(),
    )
    .unwrap();
    let ranks = graph
        .query(
            &[Seed {
                kind: SeedKind::File,
                value: "a".into(),
                weight: 1.0,
            }],
            QueryConfig::default(),
        )
        .unwrap();
    assert_eq!(ranks.files[0].path, strange);

    assert_eq!(
        serde_json::from_str::<Value>(&export::json(&ranks).unwrap()).unwrap()["files"][0]["path"],
        strange
    );
}

#[test]
fn private_declarations_resolve_seeds_without_creating_lexical_edges() {
    let mut nodes = vec![node("a.rs"), node("b.rs"), node("c.rs")];
    for item in &mut nodes {
        item.symbols.push("shared_name".into());
    }
    for item in &mut nodes[1..] {
        item.exported_symbols.push("shared_name".into());
    }
    let state = replay(&[], 1, 180, &ReplayConfig::default()).unwrap();
    let graph = Graph::build(nodes, vec![], &state, Fusion::default()).unwrap();
    let [a, b, c] = ["a.rs", "b.rs", "c.rs"].map(|path| graph.node_id(path).unwrap());
    assert_eq!(
        graph.resolve(SeedKind::Symbol, "shared_name"),
        Some(&[a, b, c][..])
    );
    assert!(graph.edge_weights(a, b).is_none());
    assert!(graph.edge_weights(b, c).unwrap()[0] > 0.0);
}

#[test]
fn backdated_rename_preserves_only_in_window_history() {
    let initial = event("initial", 80, &["old", "peer"]);
    let mut renamed = event("rename", 60, &["new", "outside"]);
    renamed.renames.push(Rename {
        from: "old".into(),
        to: "new".into(),
    });
    renamed.observations.plan_seeds = Some(vec!["outside".into()]);
    let later = event("later", 85, &["new", "peer"]);
    let cfg = ReplayConfig::default();

    let state = replay(&[initial, renamed, later.clone()], 90 * 86400, 10, &cfg).unwrap();
    let expected = replay(
        &[event("initial", 80, &["new", "peer"]), later],
        90 * 86400,
        10,
        &cfg,
    )
    .unwrap();

    assert_eq!(state.coverage.events, 2);
    assert_eq!(state.coverage.plan, 0);
    let paths = BTreeSet::from(["old", "new", "peer", "outside"]);
    let (cochange, learned) = state.raw_layers(&paths);
    let (expected_cochange, expected_learned) = expected.raw_layers(&paths);
    for (actual, expected) in [(cochange, expected_cochange), (learned, expected_learned)] {
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!((&actual.from, &actual.to), (&expected.from, &expected.to));
            assert!((actual.weight - expected.weight).abs() < 1e-12);
        }
    }
}
