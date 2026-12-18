//! Every binary whose dependency closure reaches `cairn-checkenv` installs the
//! build's implementation identity. A binary that forgot would panic on its
//! first identity read, which for a rarely used path can be long after start.
//!
//! And only bin-only packages depend on this crate. Its build script reruns on
//! every Rust edit in the workspace, so whatever depends on it recompiles on
//! every edit too; that must stay the final binaries, never a library or a test
//! target other crates' suites pay for.
use serde_json::Value;
use std::collections::{HashMap, HashSet};

/// What a binary's `main` calls.
const INSTALL: &str = "cairn_build_id::install();";
/// What an example's `main` calls: an example takes its package's
/// dev-dependencies, which every test target of that package takes too.
const EXAMPLE_INSTALL: &str = "cairn_checkenv::install_checkout_identity(";

// Frozen-input replay has no identity consumer and must not hash the checkout.
const NO_IDENTITY_EXAMPLES: [(&str, &str); 1] = [("cairn-fleet", "execution_placement")];

fn workspace_metadata() -> Value {
    let output = std::process::Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--offline",
            "--locked",
            "--all-features",
            "--format-version",
            "1",
            "--manifest-path",
        ])
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/../../Cargo.toml"))
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn every_binary_that_reaches_the_identity_installs_it() {
    let graph = workspace_metadata();
    let packages: HashMap<&str, &Value> = graph["packages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|package| (package["id"].as_str().unwrap(), package))
        .collect();
    let nodes: HashMap<&str, &Value> = graph["resolve"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| (node["id"].as_str().unwrap(), node))
        .collect();

    // Whether a target of `root` links cairn-checkenv: normal edges everywhere,
    // plus the root's dev edges for an example, which links them.
    let reaches_checkenv = |root: &str, with_dev: bool| {
        let mut pending = vec![root];
        let mut visited = HashSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            if packages[id]["name"] == "cairn-checkenv" {
                return true;
            }
            for dependency in nodes[id]["deps"].as_array().unwrap() {
                let followed = dependency["dep_kinds"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|kind| {
                        kind["kind"].is_null() || (with_dev && id == root && kind["kind"] == "dev")
                    });
                if followed {
                    pending.push(dependency["pkg"].as_str().unwrap());
                }
            }
        }
        false
    };

    let mut checked = Vec::new();
    let mut exempted = HashSet::new();
    let mut missing = Vec::new();
    for member in graph["workspace_members"].as_array().unwrap() {
        let id = member.as_str().unwrap();
        let package = packages[id];
        for target in package["targets"].as_array().unwrap() {
            let kinds = target["kind"].as_array().unwrap();
            let example = kinds.iter().any(|kind| kind == "example");
            if !example && !kinds.iter().any(|kind| kind == "bin") {
                continue;
            }
            if !reaches_checkenv(id, example) {
                continue;
            }
            let name = format!(
                "{} {}",
                package["name"].as_str().unwrap(),
                target["name"].as_str().unwrap()
            );
            let source = std::fs::read_to_string(target["src_path"].as_str().unwrap()).unwrap();
            let identity = (
                package["name"].as_str().unwrap(),
                target["name"].as_str().unwrap(),
            );
            if example && NO_IDENTITY_EXAMPLES.contains(&identity) {
                assert!(
                    !source.contains(EXAMPLE_INSTALL) && !source.contains(INSTALL),
                    "{name} must not install an implementation identity"
                );
                exempted.insert(identity);
                continue;
            }
            if !source.contains(if example { EXAMPLE_INSTALL } else { INSTALL }) {
                missing.push(name.clone());
            }
            checked.push(name);
        }
    }
    assert!(
        missing.is_empty(),
        "these targets link cairn-checkenv but never install the identity in main \
         (a binary calls `{INSTALL}`, an example `{EXAMPLE_INSTALL}env!(\"CARGO_MANIFEST_DIR\"))`): \
         {missing:?}"
    );
    for expected in NO_IDENTITY_EXAMPLES {
        assert!(
            exempted.contains(&expected),
            "{expected:?} was not visited as an example reaching cairn-checkenv"
        );
    }
    for expected in [
        "cairn-orch cairn-orch",
        "cairn-server cairn-server",
        "cairn-exec-bin cairn-exec",
    ] {
        assert!(
            checked.iter().any(|name| name == expected),
            "{expected} no longer reaches cairn-checkenv; checked {checked:?}"
        );
    }
}

#[test]
fn only_bin_only_packages_depend_on_the_build_identity() {
    let graph = workspace_metadata();
    let mut dependents = Vec::new();
    let mut violations = Vec::new();
    for package in graph["packages"].as_array().unwrap() {
        let Some(dependency) = package["dependencies"]
            .as_array()
            .unwrap()
            .iter()
            .find(|dependency| dependency["name"] == "cairn-build-id")
        else {
            continue;
        };
        let name = package["name"].as_str().unwrap();
        dependents.push(name);
        if !dependency["kind"].is_null() {
            violations.push(format!(
                "{name} lists it as a {} dependency, which every one of its test targets takes",
                dependency["kind"].as_str().unwrap_or("non-normal")
            ));
        }
        // The package's own integration tests pay for the rerun, but nothing
        // another crate links does.
        let shared = package["targets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|target| {
                target["kind"].as_array().unwrap().iter().any(|kind| {
                    !["bin", "test", "bench", "custom-build"].contains(&kind.as_str().unwrap())
                })
            });
        if let Some(target) = shared {
            violations.push(format!(
                "{name} has a {} target `{}`, which would compile against it",
                target["kind"][0].as_str().unwrap(),
                target["name"].as_str().unwrap()
            ));
        }
    }
    assert!(
        violations.is_empty(),
        "cairn-build-id reruns on every Rust edit, so only bin-only packages may depend \
         on it, as a normal dependency (move the binary into a package of its own, as \
         cairn-exec-bin does): {violations:?}"
    );
    for expected in ["cairn-orch", "cairn-server", "cairn-exec-bin"] {
        assert!(
            dependents.contains(&expected),
            "{expected} no longer depends on cairn-build-id; dependents {dependents:?}"
        );
    }
}
