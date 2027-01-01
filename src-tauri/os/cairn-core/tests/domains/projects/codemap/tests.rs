use cairn_core::projects::codemap::{join_churn, CodeMap};
use cairn_core_base::projects::codemap_cache::{TreeFile, TreeProjection};
use std::collections::HashMap;

fn tree() -> TreeProjection {
    TreeProjection {
        base_commit_sha: "abc123".to_string(),
        computed_at: 1_700_000_000,
        files: vec![
            TreeFile {
                path: "src/lib.rs".to_string(),
                language: "rust".to_string(),
                size_bytes: 120,
                line_count: 7,
            },
            TreeFile {
                path: "web/app.tsx".to_string(),
                language: "tsx".to_string(),
                size_bytes: 40,
                line_count: 3,
            },
        ],
        imports: vec![("web/app.tsx".to_string(), "src/lib.rs".to_string())],
    }
}

#[test]
fn churn_joins_onto_the_walked_inventory_by_path() {
    let churn = HashMap::from([("src/lib.rs".to_string(), (30, 4))]);
    let map = join_churn(tree(), &churn);

    assert_eq!(map.files[0].churn_additions, 30);
    assert_eq!(map.files[0].churn_deletions, 4);
    assert_eq!(map.files[1].churn_additions, 0);
    assert_eq!(map.files[1].churn_deletions, 0);
}

#[test]
fn the_payload_serializes_edges_as_pairs() {
    let map = join_churn(tree(), &HashMap::new());
    let json = serde_json::to_string(&map).unwrap();
    assert_eq!(serde_json::from_str::<CodeMap>(&json).unwrap(), map);
    assert!(json.contains(r#""imports":[["web/app.tsx","src/lib.rs"]]"#));
}
