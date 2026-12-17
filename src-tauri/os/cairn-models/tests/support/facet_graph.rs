// WHY: included by #[path] from many crates' boundary tests, each calling only some of these items.
#![allow(dead_code)]

use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

pub const PUBLIC_ROOTS: &[&str] = &[
    "cairn-models",
    "cairn-llm-wire",
    "cairn-image-wire",
    "cairn-speech-wire",
    "cairn-models-types",
    "cairn-credentials",
    "cairn-inference",
];

pub const LEAF_ROOTS: &[&str] = &[
    "cairn-llm-wire",
    "cairn-image-wire",
    "cairn-speech-wire",
    "cairn-models-types",
];

pub const LEAF_INFRASTRUCTURE: &[&str] = &["cairn-tls"];

pub const PUBLIC_FORBIDDEN: &[&str] = &[
    "cairn-core",
    "cairn-db",
    "cairn-transport",
    "cairn-session",
    "cairn-analytics",
    "cairn-config",
    "cairn-checkenv",
    "cairn-orch",
    "cairn-server",
    "cairn-exec",
    "cairn-tokenize",
    "turso",
    PRIVATE_CRATE,
];

pub const PRIVATE_CRATE: &str = "cairn-models-subscriptions";

pub const PRIVATE_FORBIDDEN: &[&str] = &[
    "cairn-core",
    "cairn-db",
    "cairn-transport",
    "cairn-session",
    "cairn-analytics",
    "turso",
];

struct Package {
    name: String,
    manifest: PathBuf,
}

pub struct Graph {
    packages: HashMap<String, Package>,
    members: HashSet<String>,
    edges: HashMap<String, Vec<(String, bool)>>,
}

#[path = "workspace_metadata.rs"]
mod workspace_metadata;

impl Graph {
    pub fn load(manifest_dir: &str) -> Graph {
        let crate_manifest = Path::new(manifest_dir).join("Cargo.toml");
        let mut failures = Vec::new();
        for dir in Path::new(manifest_dir).ancestors() {
            let candidate = dir.join("Cargo.toml");
            let is_workspace = std::fs::read_to_string(&candidate)
                .is_ok_and(|text| text.lines().any(|line| line.trim() == "[workspace]"));
            if !is_workspace {
                continue;
            }
            match workspace_metadata::metadata(&candidate) {
                Ok(graph) => {
                    let graph = Graph::from_metadata(&graph);
                    if graph
                        .members
                        .iter()
                        .any(|id| graph.packages[id].manifest == crate_manifest)
                    {
                        return graph;
                    }
                    failures.push(format!("{}: not a member", candidate.display()));
                }
                Err(err) => panic!("{err}\nmanifest: {}", candidate.display()),
            }
        }
        panic!(
            "no workspace above {manifest_dir} builds it:\n{}",
            failures.join("\n")
        );
    }

    pub fn from_metadata(graph: &Value) -> Graph {
        let packages = graph["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|package| {
                (
                    package["id"].as_str().unwrap().to_string(),
                    Package {
                        name: package["name"].as_str().unwrap().to_string(),
                        manifest: PathBuf::from(package["manifest_path"].as_str().unwrap()),
                    },
                )
            })
            .collect();
        let members = graph["workspace_members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_str().unwrap().to_string())
            .collect();
        let edges = graph["resolve"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|node| {
                let deps = node["deps"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|dep| {
                        let non_dev = dep["dep_kinds"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .any(|kind| kind["kind"] != "dev");
                        (dep["pkg"].as_str().unwrap().to_string(), non_dev)
                    })
                    .collect();
                (node["id"].as_str().unwrap().to_string(), deps)
            })
            .collect();
        Graph {
            packages,
            members,
            edges,
        }
    }

    fn id_of(&self, name: &str) -> Option<&str> {
        self.members
            .iter()
            .find(|id| self.packages[id.as_str()].name == name)
            .or_else(|| {
                self.packages
                    .iter()
                    .find(|(_, package)| package.name == name)
                    .map(|(id, _)| id)
            })
            .map(String::as_str)
    }

    pub fn exists(&self, name: &str) -> bool {
        self.id_of(name).is_some()
    }

    fn public_root(&self) -> Option<&Path> {
        let id = self.id_of("cairn-models")?;
        self.packages[id].manifest.parent()?.parent()
    }

    fn in_os(&self, id: &str) -> bool {
        self.public_root()
            .is_some_and(|root| self.packages[id].manifest.starts_with(root))
    }

    fn closure(&self, root_id: &str) -> HashMap<String, Option<String>> {
        let mut reached: HashMap<String, Option<String>> = HashMap::new();
        reached.insert(root_id.to_string(), None);
        let mut pending = vec![root_id.to_string()];
        while let Some(id) = pending.pop() {
            for (dep, non_dev) in self.edges.get(&id).into_iter().flatten() {
                if (id == root_id || *non_dev) && !reached.contains_key(dep) {
                    reached.insert(dep.clone(), Some(id.clone()));
                    pending.push(dep.clone());
                }
            }
        }
        reached
    }

    fn chain(&self, reached: &HashMap<String, Option<String>>, id: &str) -> String {
        let mut names = vec![self.packages[id].name.clone()];
        let mut cursor = reached[id].clone();
        while let Some(parent) = cursor {
            names.push(self.packages[&parent].name.clone());
            cursor = reached[&parent].clone();
        }
        names.reverse();
        names.join(" -> ")
    }

    fn reaches(&self, root: &str, forbidden: &[&str]) -> Vec<String> {
        let Some(root_id) = self.id_of(root) else {
            return Vec::new();
        };
        let reached = self.closure(root_id);
        let mut violations: Vec<String> = reached
            .keys()
            .filter(|id| id.as_str() != root_id)
            .filter(|id| forbidden.contains(&self.packages[id.as_str()].name.as_str()))
            .map(|id| {
                format!(
                    "{root} reaches {}: {}",
                    self.packages[id.as_str()].name,
                    self.chain(&reached, id)
                )
            })
            .collect();
        violations.sort();
        violations
    }

    pub fn public_violations(&self) -> Vec<String> {
        let mut violations = Vec::new();
        for root in PUBLIC_ROOTS {
            let Some(root_id) = self.id_of(root) else {
                violations.push(format!("public facet crate {root} is not in the workspace"));
                continue;
            };
            violations.extend(self.reaches(root, PUBLIC_FORBIDDEN));
            let reached = self.closure(root_id);
            for id in reached.keys().filter(|id| id.as_str() != root_id) {
                if !self.members.contains(id) {
                    continue;
                }
                let name = &self.packages[id.as_str()].name;
                if LEAF_ROOTS.contains(root) && !LEAF_INFRASTRUCTURE.contains(&name.as_str()) {
                    violations.push(format!(
                        "{root} must reach no workspace crate, but reaches {name}: {}",
                        self.chain(&reached, id)
                    ));
                }
                if !self.in_os(id) {
                    violations.push(format!(
                        "{root} reaches {name}, which lives outside os/: {}",
                        self.chain(&reached, id)
                    ));
                }
            }
        }
        for infrastructure in LEAF_INFRASTRUCTURE {
            let Some(infrastructure_id) = self.id_of(infrastructure) else {
                continue;
            };
            let reached = self.closure(infrastructure_id);
            for id in reached
                .keys()
                .filter(|id| id.as_str() != infrastructure_id && self.members.contains(*id))
            {
                violations.push(format!(
                    "{infrastructure} must reach no workspace crate, but reaches {}: {}",
                    self.packages[id.as_str()].name,
                    self.chain(&reached, id)
                ));
            }
        }
        let mut os_members: Vec<&String> =
            self.members.iter().filter(|id| self.in_os(id)).collect();
        os_members.sort();
        for id in os_members {
            violations.extend(self.reaches(&self.packages[id.as_str()].name, &[PRIVATE_CRATE]));
        }
        violations.sort();
        violations.dedup();
        violations
    }

    pub fn private_violations(&self) -> Vec<String> {
        let mut violations = self.public_violations();
        violations.extend(self.reaches(PRIVATE_CRATE, PRIVATE_FORBIDDEN));
        for name in PUBLIC_ROOTS
            .iter()
            .chain(LEAF_INFRASTRUCTURE)
            .chain(PUBLIC_FORBIDDEN)
            .chain(PRIVATE_FORBIDDEN)
            .chain(std::iter::once(&PRIVATE_CRATE))
        {
            if !self.exists(name) {
                violations.push(format!(
                    "{name} is named by the facet boundary but absent from the workspace"
                ));
            }
        }
        violations.sort();
        violations.dedup();
        violations
    }
}

impl Graph {
    pub fn external_host_violations(&self, manifest_dir: &str) -> Vec<String> {
        let manifest = Path::new(manifest_dir).join("Cargo.toml");
        let Some(host) = self
            .members
            .iter()
            .find(|id| self.packages[id.as_str()].manifest == manifest)
            .map(|id| self.packages[id.as_str()].name.clone())
        else {
            return vec![format!(
                "{manifest_dir} is not a member of its own workspace"
            )];
        };
        let forbidden: Vec<&str> = PUBLIC_FORBIDDEN
            .iter()
            .copied()
            .filter(|name| *name != PRIVATE_CRATE)
            .collect();
        let mut violations = self.reaches(&host, &forbidden);
        if self.reaches(&host, &["cairn-models"]).is_empty() {
            violations.push(format!("{host} does not reach cairn-models"));
        }
        violations
    }
}

pub fn assert_external_host(manifest_dir: &str) {
    let violations = Graph::load(manifest_dir).external_host_violations(manifest_dir);
    assert!(
        violations.is_empty(),
        "external host boundary violated:\n  {}",
        violations.join("\n  ")
    );
}

pub fn assert_public_facet(manifest_dir: &str) {
    let violations = Graph::load(manifest_dir).public_violations();
    assert!(
        violations.is_empty(),
        "cairn-models facet boundary violated:\n  {}",
        violations.join("\n  ")
    );
}

pub fn assert_private_facet(manifest_dir: &str) {
    let violations = Graph::load(manifest_dir).private_violations();
    assert!(
        violations.is_empty(),
        "cairn-models facet boundary violated:\n  {}",
        violations.join("\n  ")
    );
}
