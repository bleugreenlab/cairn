use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};

use cairn_codec::objects::ObjectStore;
use instinct_ir_bloom::{BranchOverlay, Contribution, Layer, QueryConfig, Seed, SeedKind};
use instinct_ir_extract::Snapshot;
use serde::Serialize;

use crate::facts::{
    is_regular, limits, links, mentions_of, read_source, skeleton, symbols, Family, FileFacts,
    Link, MAX_WORKERS,
};
use crate::graph::{crate_edges, has_children, node, ImpactGraph};
use crate::manifests::{is_manifest, join_name, parent, Layout};

const MAX_OVERLAY_FILES: usize = 400;
const MAX_REASONS: usize = 3;
const FILES_PER_WORKER: usize = 4;

#[derive(Clone, Copy)]
pub struct BranchChange<'a> {
    pub store: &'a ObjectStore,
    pub fork: &'a str,
    pub tip: &'a str,
}

pub struct ImpactRequest<'a> {
    pub seeds: &'a [String],
    pub branch: Option<BranchChange<'a>>,
    pub limit: usize,
    pub visible: &'a dyn Fn(&str) -> bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Impact {
    pub files: Vec<ImpactedFile>,
    pub missing: Vec<String>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ImpactedFile {
    pub path: String,
    pub score: f64,
    pub reasons: Vec<Reason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Reason {
    pub kind: ReasonKind,
    pub from: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReasonKind {
    CoChange,
    Import,
    NameOrTest,
}

impl ReasonKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::CoChange => "co-change",
            Self::Import => "import",
            Self::NameOrTest => "name or test link",
        }
    }
}

#[derive(Default)]
pub(crate) struct Overlay {
    pub(crate) changes: BranchOverlay,
    pub(crate) links: HashMap<String, Vec<Link>>,
    former: BTreeSet<String>,
    added: BTreeSet<String>,
    truncated: bool,
}

impl ImpactGraph {
    pub fn query(&self, request: &ImpactRequest<'_>) -> Result<Impact, String> {
        let seeds: BTreeSet<&str> = request.seeds.iter().map(String::as_str).collect();
        let overlay = match request.branch {
            Some(branch) => self.overlay(branch, &seeds)?,
            None => Overlay::default(),
        };
        let (known, missing): (Vec<&str>, Vec<&str>) = seeds.into_iter().partition(|path| {
            self.stored.files.contains_key(*path) || overlay.added.contains(*path)
        });
        let known: Vec<Seed> = known
            .into_iter()
            .map(|path| Seed {
                kind: SeedKind::File,
                value: path.to_string(),
                weight: 1.0,
            })
            .collect();
        let mut files = Vec::new();
        let mut top_k = request.limit;
        while !known.is_empty() {
            let ranking = self
                .base
                .query_with_overlay(
                    &overlay.changes,
                    &known,
                    QueryConfig {
                        top_k,
                        ..QueryConfig::default()
                    },
                )
                .map_err(|error| error.to_string())?;
            let exhausted = ranking.files.len() < top_k;
            files = ranking
                .files
                .into_iter()
                .filter(|file| (request.visible)(&file.path))
                .take(request.limit)
                .map(|file| ImpactedFile {
                    reasons: self.reasons(&overlay, &file.path, file.contributions, request),
                    path: file.path,
                    score: file.score,
                })
                .collect();
            if exhausted || files.len() == request.limit {
                break;
            }
            top_k = top_k.saturating_mul(4);
        }
        Ok(Impact {
            files,
            missing: missing.into_iter().map(str::to_string).collect(),
            truncated: overlay.truncated,
        })
    }

    fn reasons(
        &self,
        overlay: &Overlay,
        path: &str,
        mut contributions: Vec<Contribution>,
        request: &ImpactRequest<'_>,
    ) -> Vec<Reason> {
        contributions.sort_by(|a, b| b.score.total_cmp(&a.score));
        let mut out: Vec<Reason> = Vec::new();
        for contribution in contributions {
            let hidden = |path: &str| !(request.visible)(path);
            if hidden(&contribution.seed) || contribution.via.as_deref().is_some_and(hidden) {
                continue;
            }
            let (from, layer) = match (&contribution.via, contribution.second_layer) {
                (Some(via), Some(layer)) => (via.as_str(), layer),
                _ => (contribution.seed.as_str(), contribution.first_layer),
            };
            let kind = match layer {
                Layer::Cochange | Layer::Learned => ReasonKind::CoChange,
                Layer::Structural if self.imports(overlay, from, path) => ReasonKind::Import,
                Layer::Structural => ReasonKind::NameOrTest,
            };
            let reason = Reason {
                kind,
                from: contribution.seed,
                via: contribution.via,
            };
            if !out.contains(&reason) {
                out.push(reason);
            }
            if out.len() == MAX_REASONS {
                break;
            }
        }
        out
    }

    fn imports(&self, overlay: &Overlay, a: &str, b: &str) -> bool {
        let links = |from: &str, to: &str| {
            overlay
                .links
                .get(from)
                .filter(|_| !overlay.former.contains(to))
                .or_else(|| self.stored.files.get(from).map(|facts| &facts.links))
                .is_some_and(|links| links.iter().any(|link| link.to == to))
        };
        links(a, b) || links(b, a)
    }

    pub(crate) fn importers_of(&self, path: &str) -> &[String] {
        self.importers.get(path).map_or(&[], Vec::as_slice)
    }

    // WHY: an import can fall back to a parent module or package, so a file that
    // appears or disappears also moves imports recorded against those.
    fn fallback_targets(&self, path: &str) -> Vec<String> {
        let dir = parent(path);
        if path.ends_with(".rs") {
            let mut out = vec![format!("{dir}.rs")];
            out.extend(["mod.rs", "lib.rs", "main.rs"].map(|name| join_name(dir, name)));
            out
        } else if path.ends_with(".py") {
            vec![format!("{dir}.py"), join_name(dir, "__init__.py")]
        } else if path.ends_with(".go") {
            let prefix = join_name(dir, "");
            self.stored
                .files
                .range(prefix.clone()..)
                .map(|(sibling, _)| sibling)
                .take_while(|sibling| sibling.starts_with(&prefix))
                .find(|sibling| sibling.ends_with(".go") && parent(sibling) == dir)
                .cloned()
                .into_iter()
                .collect()
        } else {
            Vec::new()
        }
    }

    pub(crate) fn overlay(
        &self,
        branch: BranchChange<'_>,
        seeds: &BTreeSet<&str>,
    ) -> Result<Overlay, String> {
        let store = branch.store;
        let mut changes = store
            .name_status(branch.fork, branch.tip, &limits())
            .map_err(|error| error.to_string())?;
        let truncated = changes.len() > MAX_OVERLAY_FILES;
        if truncated {
            changes.sort_by_key(|change| !seeds.contains(change.path.as_str()));
            changes.truncate(MAX_OVERLAY_FILES);
        }
        let base = &self.stored.files;
        let mut manifests = self.stored.manifests.clone();
        let mut listed: BTreeMap<String, String> = BTreeMap::new();
        let mut absent = BTreeSet::new();
        let mut moved = Vec::new();
        for change in changes {
            let path = change.path;
            let now = change
                .new_oid
                .filter(|_| change.new_mode.is_some_and(is_regular));
            if let Some(oid) = now {
                if is_manifest(&path) {
                    let text = read_source(store, &oid)?
                        .and_then(|bytes| String::from_utf8(bytes).ok())
                        .unwrap_or_default();
                    manifests.insert(path.clone(), text);
                }
                if !base.contains_key(&path) {
                    moved.push(path.clone());
                }
                listed.insert(path, oid);
            } else if base.contains_key(&path) {
                moved.push(path.clone());
                manifests.remove(&path);
                absent.insert(path);
            }
        }
        let added: BTreeSet<String> = moved
            .iter()
            .filter(|path| listed.contains_key(*path))
            .cloned()
            .collect();
        // WHY: a deleted seed keeps its node, so its history and former importers still rank,
        // but no import may resolve to it. Seeds never appear in results.
        let (former, deleted): (BTreeSet<String>, BTreeSet<String>) = absent
            .iter()
            .cloned()
            .partition(|path| seeds.contains(path.as_str()));
        let mentions = mentions_of(
            moved.iter().map(String::as_str),
            &manifests,
            usize::MAX,
            |dir| has_children(base, dir),
        );
        let direct: BTreeSet<&String> = moved
            .iter()
            .flat_map(|path| self.importers_of(path))
            .collect();
        let fallback: BTreeSet<String> = moved
            .iter()
            .flat_map(|path| self.fallback_targets(path))
            .collect();
        let indirect: BTreeSet<&String> = fallback
            .iter()
            .flat_map(|target| self.importers_of(target))
            .collect();
        for importer in direct.iter().chain(indirect.difference(&direct)) {
            if listed.len() >= 2 * MAX_OVERLAY_FILES {
                break;
            }
            if absent.contains(*importer) || listed.contains_key(*importer) {
                continue;
            }
            let oid = &base[*importer].oid;
            let affected = direct.contains(importer)
                || match Family::of(importer).and_then(|family| mentions.get(&family)) {
                    Some(mentions) => {
                        read_source(store, oid)?.is_some_and(|bytes| mentions.matches(&bytes))
                    }
                    None => false,
                };
            if affected {
                listed.insert((*importer).clone(), oid.clone());
            }
        }

        let layout = Layout::new(&manifests);
        let present: BTreeSet<&String> = base
            .keys()
            .filter(|path| !absent.contains(*path))
            .chain(listed.keys())
            .collect();
        let mut snapshot = skeleton(present.iter().copied(), &manifests);
        for (path, oid) in &listed {
            snapshot.insert(path.clone(), read_source(store, oid)?.unwrap_or_default());
        }
        let mut nodes = Vec::with_capacity(listed.len());
        let mut links = HashMap::with_capacity(listed.len());
        for (path, facts) in self.read_listed(&listed, &snapshot, &layout)? {
            nodes.push(node(path, &facts, &layout));
            links.insert(path.clone(), facts.links);
        }
        let mut structural: Vec<_> = links
            .iter()
            .flat_map(|(from, links)| links.iter().flat_map(|link| link.weigh(from)))
            .collect();
        for path in listed.keys() {
            for importer in self.importers_of(path) {
                if !listed.contains_key(importer) && !deleted.contains(importer) {
                    structural.extend(
                        base[importer]
                            .links
                            .iter()
                            .filter(|link| &link.to == path)
                            .flat_map(|link| link.weigh(importer)),
                    );
                }
            }
        }
        for path in &former {
            for importer in self.importers_of(path) {
                if listed.contains_key(importer) {
                    structural.extend(
                        base[importer]
                            .links
                            .iter()
                            .filter(|link| &link.to == path)
                            .flat_map(|link| link.weigh(importer)),
                    );
                }
            }
        }
        structural.extend(
            crate_edges(present.iter().copied(), &layout)
                .into_iter()
                .filter(|edge| listed.contains_key(&edge.from) || listed.contains_key(&edge.to)),
        );
        Ok(Overlay {
            changes: BranchOverlay {
                files: nodes,
                deleted: deleted.into_iter().collect(),
                structural,
            },
            links,
            former,
            added,
            truncated,
        })
    }

    fn read_listed<'a>(
        &self,
        listed: &'a BTreeMap<String, String>,
        snapshot: &Snapshot,
        layout: &Layout,
    ) -> Result<Vec<(&'a String, FileFacts)>, String> {
        let paths: Vec<_> = listed.iter().collect();
        let next = AtomicUsize::new(0);
        let worker = || {
            let mut out = Vec::new();
            while let Some((path, oid)) = paths.get(next.fetch_add(1, Ordering::Relaxed)) {
                let known = self
                    .stored
                    .files
                    .get(*path)
                    .filter(|facts| &facts.oid == *oid);
                let (symbols, exported) = match known {
                    Some(facts) => (facts.symbols.clone(), facts.exported.clone()),
                    None => symbols(path, &snapshot[*path]),
                };
                let links = links([path.as_str()], snapshot, layout)
                    .remove(*path)
                    .unwrap_or_default();
                let facts = FileFacts {
                    oid: (*oid).clone(),
                    symbols,
                    exported,
                    links,
                };
                out.push((*path, facts));
            }
            out
        };
        let workers = (paths.len() / FILES_PER_WORKER).min(MAX_WORKERS);
        if workers < 2 {
            return Ok(worker());
        }
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..workers).map(|_| scope.spawn(worker)).collect();
            let mut out = Vec::new();
            for handle in handles {
                out.extend(
                    handle
                        .join()
                        .map_err(|_| "source extraction panicked".to_string())?,
                );
            }
            Ok(out)
        })
    }
}
