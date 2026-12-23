use std::collections::BTreeMap;

use serde::Deserialize;

pub(crate) type Manifests = BTreeMap<String, String>;

pub(crate) fn is_cargo(path: &str) -> bool {
    path == "Cargo.toml" || path.ends_with("/Cargo.toml")
}

pub(crate) fn is_go(path: &str) -> bool {
    path == "go.mod" || path.ends_with("/go.mod")
}

pub(crate) fn is_manifest(path: &str) -> bool {
    is_cargo(path) || is_go(path)
}

#[derive(Default, Deserialize)]
struct CargoManifest {
    package: Option<Package>,
    #[serde(default)]
    dependencies: BTreeMap<String, toml::Value>,
    #[serde(default, rename = "dev-dependencies")]
    dev: BTreeMap<String, toml::Value>,
    #[serde(default, rename = "build-dependencies")]
    build: BTreeMap<String, toml::Value>,
}

#[derive(Deserialize)]
struct Package {
    name: String,
}

#[derive(Debug, Default)]
pub(crate) struct Layout {
    packages: BTreeMap<String, String>,
    pub crate_roots: BTreeMap<String, String>,
    pub dependencies: Vec<(String, String)>,
}

impl Layout {
    pub fn new(manifests: &Manifests) -> Self {
        let mut layout = Self::default();
        for (path, text) in manifests.iter().filter(|(path, _)| is_cargo(path)) {
            // WHY: a branch can hold a half-edited manifest, and one bad file must not
            // cost the project its graph.
            let Ok(manifest) = toml::from_str::<CargoManifest>(text) else {
                continue;
            };
            let dir = parent(path);
            if let Some(package) = manifest.package {
                layout.packages.insert(dir.to_string(), package.name);
            }
            for dependency in [manifest.dependencies, manifest.dev, manifest.build]
                .into_iter()
                .flat_map(BTreeMap::into_values)
            {
                let target = dependency
                    .get("path")
                    .and_then(toml::Value::as_str)
                    .and_then(|relative| join(dir, relative));
                if let Some(target) = target {
                    layout
                        .dependencies
                        .push((path.clone(), join_name(&target, "Cargo.toml")));
                }
            }
        }
        let mut roots: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (dir, name) in &layout.packages {
            roots
                .entry(name.replace('-', "_"))
                .or_default()
                .push(format!("{}/", join_name(dir, "src")));
        }
        layout.crate_roots = roots
            .into_iter()
            .filter_map(|(name, mut dirs)| (dirs.len() == 1).then(|| (name, dirs.remove(0))))
            .collect();
        layout
    }

    pub fn crate_name(&self, path: &str) -> Option<String> {
        let mut dir = path;
        while !dir.is_empty() {
            dir = parent(dir);
            if let Some(name) = self.packages.get(dir) {
                return Some(name.clone());
            }
        }
        None
    }
}

pub(crate) fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

pub(crate) fn file_name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

pub(crate) fn join_name(dir: &str, name: &str) -> String {
    if dir.is_empty() {
        name.to_string()
    } else {
        format!("{dir}/{name}")
    }
}

fn join(dir: &str, relative: &str) -> Option<String> {
    if relative.starts_with('/') || relative.contains(['\\', ':']) {
        return None;
    }
    let mut parts: Vec<&str> = dir.split('/').filter(|part| !part.is_empty()).collect();
    for part in relative.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            part => parts.push(part),
        }
    }
    Some(parts.join("/"))
}
