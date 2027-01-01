use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::bloom::WeightedEdge;
use crate::extract::language::{structural_edges_for, Language, StructuralKind};
use crate::extract::{declarations, Snapshot};
use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, ObjectStore};
use serde::{Deserialize, Serialize};

use crate::identifiers::{source_names, SourceNames};
use crate::lexical::file_words;
use crate::manifests::{file_name, is_go, join_name, parent, Layout, Manifests};

pub(crate) const MAX_WORKERS: usize = 4;
const CHUNK: usize = 32;
const MAX_SOURCE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_NAMES: usize = 16;
const READ_DEADLINE: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct FileFacts {
    pub oid: String,
    pub symbols: Vec<String>,
    pub exported: Vec<String>,
    pub references: Vec<String>,
    pub links: Vec<Link>,
    pub words: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct Link {
    pub to: String,
    pub module: bool,
}

impl Link {
    pub fn weigh(&self, from: &str) -> [WeightedEdge; 2] {
        let (forward, reverse) = if self.module { (2.0, 1.5) } else { (1.5, 1.2) };
        [
            WeightedEdge::new(from, &self.to, forward),
            WeightedEdge::new(&self.to, from, reverse),
        ]
    }
}

pub(crate) fn limits() -> ObjectReadLimits {
    ObjectReadLimits::new(Some(128), None, Some(MAX_SOURCE_BYTES), READ_DEADLINE)
}

pub(crate) fn is_regular(mode: u16) -> bool {
    mode & 0o170_000 == 0o100_000
}

pub(crate) fn read_source(store: &ObjectStore, oid: &str) -> Result<Option<Vec<u8>>, String> {
    match store.blob(oid, &limits()) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(ObjectReadError::BlobLimitExceeded { .. }) => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub(crate) fn altered(path: &str, old: &[u8], new: &[u8]) -> BTreeSet<String> {
    let kept: BTreeSet<_> = declarations(path, new)
        .into_iter()
        .map(|declaration| (declaration.name, declaration.exported, declaration.summary))
        .collect();
    declarations(path, old)
        .into_iter()
        .map(|declaration| (declaration.name, declaration.exported, declaration.summary))
        .filter(|declaration| !kept.contains(declaration))
        .map(|(name, _, _)| name)
        .collect()
}

pub(crate) fn skeleton<'a>(
    paths: impl IntoIterator<Item = &'a String>,
    manifests: &Manifests,
) -> Snapshot {
    paths
        .into_iter()
        .map(|path| {
            let bytes = manifests
                .get(path)
                .filter(|_| is_go(path))
                .map(|text| text.clone().into_bytes())
                .unwrap_or_default();
            (path.clone(), bytes)
        })
        .collect()
}

pub(crate) fn links<'a>(
    paths: impl IntoIterator<Item = &'a str>,
    snapshot: &Snapshot,
    layout: &Layout,
) -> HashMap<String, Vec<Link>> {
    let mut out: HashMap<String, Vec<Link>> = HashMap::new();
    for edge in structural_edges_for(paths, snapshot, &layout.crate_roots) {
        out.entry(edge.from).or_default().push(Link {
            to: edge.to,
            module: edge.kind == StructuralKind::Module,
        });
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Family {
    Rust,
    Script,
    Python,
    Cpp,
    Go,
}

impl Family {
    pub fn of(path: &str) -> Option<Self> {
        Some(match Language::for_path(path)? {
            Language::Rust => Self::Rust,
            Language::TypeScript | Language::Tsx => Self::Script,
            Language::Python => Self::Python,
            Language::Cpp => Self::Cpp,
            Language::Go => Self::Go,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mentions {
    Any(BTreeSet<String>),
    Every,
}

impl Mentions {
    pub fn matches(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Every => true,
            Self::Any(names) => {
                let text = String::from_utf8_lossy(bytes);
                names.iter().any(|name| text.contains(name.as_str()))
            }
        }
    }
}

// WHY: an importer spells the stem of the file it resolves to, or the directory of an
// index file, so only sources mentioning a moved name can resolve differently.
pub(crate) fn mentions_of<'a>(
    moved: impl IntoIterator<Item = &'a str>,
    manifests: &Manifests,
    max_names: usize,
    has_children: impl Fn(&str) -> bool,
) -> HashMap<Family, Mentions> {
    let mut out: HashMap<Family, Mentions> = HashMap::new();
    let mut mention = |family: Family, name: Option<&str>| {
        let entry = out
            .entry(family)
            .or_insert_with(|| Mentions::Any(BTreeSet::new()));
        let Some(name) = name.filter(|name| !name.is_empty()) else {
            *entry = Mentions::Every;
            return;
        };
        if let Mentions::Any(names) = entry {
            names.insert(name.to_string());
            if names.len() > max_names {
                *entry = Mentions::Every;
            }
        }
    };
    for path in moved {
        let name = file_name(path);
        let dir = parent(path);
        let stem = name.split('.').next().unwrap_or("");
        let package = file_name(dir);
        mention(
            Family::Script,
            Some(if stem == "index" { package } else { stem }),
        );
        mention(Family::Cpp, Some(stem));
        if name.ends_with(".rs") {
            mention(
                Family::Rust,
                match stem {
                    "lib" | "main" => None,
                    "mod" => Some(package),
                    stem => Some(stem),
                },
            );
        } else if name.ends_with(".py") {
            let implicit = stem == "__init__" || has_children(&join_name(dir, stem));
            mention(Family::Python, (!implicit).then_some(stem));
        } else if name.ends_with(".go") {
            let module_root = dir.is_empty() || manifests.contains_key(&join_name(dir, "go.mod"));
            mention(Family::Go, (!module_root).then_some(package));
        }
    }
    out
}

#[derive(Debug, Clone)]
pub(crate) enum Extract {
    Everything,
    LinksIf(Mentions),
    Words,
}

pub(crate) struct Extracted {
    pub path: String,
    pub names: Option<SourceNames>,
    pub words: Option<String>,
    pub links: Vec<Link>,
}

pub(crate) fn extract(
    repo: &Path,
    files: &BTreeMap<String, FileFacts>,
    manifests: &Manifests,
    layout: &Layout,
    targets: &[(String, Extract)],
) -> Result<Vec<Extracted>, String> {
    let chunks: Vec<_> = targets.chunks(CHUNK).collect();
    let next = AtomicUsize::new(0);
    let workers = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(MAX_WORKERS)
        .min(chunks.len());
    let worker = || -> Result<Vec<Extracted>, String> {
        let store = ObjectStore::new(repo, None)?;
        let mut snapshot = skeleton(files.keys(), manifests);
        let mut out = Vec::new();
        while let Some(chunk) = chunks.get(next.fetch_add(1, Ordering::Relaxed)) {
            let mut loaded = Vec::new();
            for (path, wanted) in *chunk {
                let bytes = read_source(&store, &files[path].oid)?.unwrap_or_default();
                let found = match wanted {
                    Extract::Everything => {
                        (Some(source_names(path, &bytes)), Some(file_words(&bytes)))
                    }
                    Extract::Words => {
                        out.push(Extracted {
                            path: path.clone(),
                            names: None,
                            words: Some(file_words(&bytes)),
                            links: Vec::new(),
                        });
                        continue;
                    }
                    Extract::LinksIf(mentions) if mentions.matches(&bytes) => (None, None),
                    Extract::LinksIf(_) => continue,
                };
                snapshot.insert(path.clone(), bytes);
                loaded.push((path, found));
            }
            let mut found = links(
                loaded.iter().map(|(path, _)| path.as_str()),
                &snapshot,
                layout,
            );
            for (path, (names, words)) in loaded {
                snapshot.insert(path.clone(), Vec::new());
                out.push(Extracted {
                    links: found.remove(path).unwrap_or_default(),
                    path: path.clone(),
                    names,
                    words,
                });
            }
        }
        Ok(out)
    };
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers).map(|_| scope.spawn(worker)).collect();
        let mut out = Vec::new();
        for handle in handles {
            out.extend(
                handle
                    .join()
                    .map_err(|_| "source extraction panicked".to_string())??,
            );
        }
        Ok(out)
    })
}
