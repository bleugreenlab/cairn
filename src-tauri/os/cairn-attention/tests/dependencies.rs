//! An attention engine must build and test without importing its application host.
#[path = "../../cairn-models/tests/support/workspace_metadata.rs"]
mod workspace_metadata;

use serde_json::Value;
use std::collections::{HashMap, HashSet};

#[test]
fn attention_runtime_and_tests_do_not_depend_on_application_hosts() {
    let graph = workspace_metadata::metadata(std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../Cargo.toml"
    )))
    .unwrap_or_else(|err| panic!("{err}"));
    let packages: HashMap<&str, &str> = graph["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|package| {
            (
                package["id"].as_str().unwrap(),
                package["name"].as_str().unwrap(),
            )
        })
        .collect();
    let nodes: HashMap<&str, &Value> = graph["resolve"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| (node["id"].as_str().unwrap(), node))
        .collect();
    for root in ["cairn-attention"] {
        let root_id = *packages.iter().find(|(_, name)| **name == root).unwrap().0;
        let mut pending = vec![root_id];
        let mut visited = HashSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let name = packages[id];
            assert!(
                !matches!(
                    name,
                    "cairn-core"
                        | "cairn"
                        | "cairn-exec"
                        | "cairn-transport"
                        | "cairn-orch"
                        | "cairn-server"
                        | "cairn-checkenv"
                        | "cairn-session"
                        | "cairn-workflow"
                ),
                "{root} must not reach application host {name}"
            );
            for dependency in nodes[id]["deps"].as_array().unwrap() {
                // Include normal/build edges everywhere and dev edges at the
                // root. Dependency crates' tests are not part of this build.
                if dependency["dep_kinds"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|kind| id == root_id || kind["kind"] != "dev")
                {
                    pending.push(dependency["pkg"].as_str().unwrap());
                }
            }
        }
    }
}
