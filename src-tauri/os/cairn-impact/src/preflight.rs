use std::collections::{BTreeMap, BTreeSet};

use cairn_codec::diff::render_range_patch;
use cairn_codec::objects::{ObjectStore, TreeEntryKind};
use instinct_ir_extract::preflight::preflight_with_importers;
use instinct_ir_extract::{parse_diff, Snapshot};
use serde::{Deserialize, Serialize};

use crate::facts::{altered, is_regular, limits, read_source, Family, Mentions};
use crate::graph::ImpactGraph;

const MAX_IMPORTERS: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "kebab-case")]
pub enum Preflight {
    NotApplicable,
    #[serde(rename_all = "camelCase")]
    Checked {
        findings: Vec<Finding>,
        unjudged: usize,
        truncated: bool,
    },
    NotRun {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    pub check_id: String,
    pub file: String,
    pub line: u64,
    pub symbol: String,
    pub declaration: Declaration,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Declaration {
    pub file: String,
    pub line: u64,
}

#[derive(Deserialize)]
struct Coverage {
    file: String,
}

#[derive(Deserialize)]
struct Outcome {
    findings: Vec<Finding>,
    coverage: Vec<Coverage>,
}

pub fn preflight(graph: &ImpactGraph, store: &ObjectStore, base: &str, tip: &str) -> Preflight {
    check(graph, store, base, tip).unwrap_or_else(|reason| Preflight::NotRun { reason })
}

fn provable(path: &str) -> bool {
    matches!(Family::of(path), Some(Family::Rust | Family::Script))
}

fn representable(path: &str) -> bool {
    !path.contains(['\\', '\0', ':', '\n', '"'])
        && path
            .split('/')
            .all(|part| !matches!(part, "" | "." | "..") && !part.eq_ignore_ascii_case(".git"))
}

fn text(store: &ObjectStore, oid: Option<&str>) -> Result<Option<Vec<u8>>, String> {
    let Some(oid) = oid else {
        return Ok(Some(Vec::new()));
    };
    Ok(read_source(store, oid)?
        .filter(|bytes| !bytes.contains(&0) && std::str::from_utf8(bytes).is_ok()))
}

fn check(
    graph: &ImpactGraph,
    store: &ObjectStore,
    base: &str,
    tip: &str,
) -> Result<Preflight, String> {
    let changes = store
        .name_status(base, tip, &limits())
        .map_err(|error| error.to_string())?;
    if !changes.iter().any(|change| provable(&change.path)) {
        return Ok(Preflight::NotApplicable);
    }
    let tree: BTreeMap<String, String> = store
        .walk_commit(base, "", &limits())
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter(|item| item.kind == TreeEntryKind::Blob && representable(&item.path))
        .map(|item| (item.path, item.oid))
        .collect();
    let mut before: Snapshot = tree.keys().map(|path| (path.clone(), Vec::new())).collect();
    let mut after = before.clone();
    let mut judged = BTreeSet::new();
    let mut broken = Vec::new();
    for change in &changes {
        let path = &change.path;
        if !representable(path) {
            continue;
        }
        let regular = [change.old_mode, change.new_mode]
            .into_iter()
            .flatten()
            .all(is_regular);
        let sides = if provable(path) && regular && change.old_oid != change.new_oid {
            text(store, change.old_oid.as_deref())?.zip(text(store, change.new_oid.as_deref())?)
        } else {
            None
        };
        let Some((old, new)) = sides else {
            // WHY: present on both sides, a change no rule can judge makes a resolution
            // ambiguous rather than broken.
            before.entry(path.clone()).or_default();
            after.entry(path.clone()).or_default();
            continue;
        };
        judged.insert(path.as_str());
        let names = altered(path, &old, &new);
        if !names.is_empty() {
            broken.push((path, Mentions::Any(names)));
        }
        if change.old_oid.is_some() {
            before.insert(path.clone(), old);
        }
        if change.new_oid.is_some() {
            after.insert(path.clone(), new);
        } else {
            after.remove(path);
        }
    }
    if judged.is_empty() {
        return Err("no changed Rust or TypeScript file could be read as text".to_string());
    }

    // WHY: a rule fires on an importer only over a declaration that went away or changed,
    // and the importer has to spell that name.
    let changed: BTreeSet<&str> = changes.iter().map(|change| change.path.as_str()).collect();
    let mut candidates: BTreeSet<&str> = broken
        .iter()
        .flat_map(|(path, _)| graph.importers_of(path))
        .map(String::as_str)
        .collect();
    // WHY: the graph knows the imports of its own commit, and this base can differ from it:
    // a parent branch adds importers, and an older base has ones that have since changed.
    let diverged = store
        .name_status(graph.commit(), base, &limits())
        .map_err(|error| error.to_string())?;
    candidates.extend(
        diverged
            .iter()
            .map(|change| change.path.as_str())
            .filter(|path| provable(path)),
    );
    let mut importers = BTreeSet::new();
    let mut truncated = false;
    for candidate in candidates {
        let Some(oid) = tree.get(candidate).filter(|_| !changed.contains(candidate)) else {
            continue;
        };
        let Some(bytes) = text(store, Some(oid))?
            .filter(|bytes| broken.iter().any(|(_, names)| names.matches(bytes)))
        else {
            continue;
        };
        if importers.len() == MAX_IMPORTERS {
            truncated = true;
            break;
        }
        before.insert(candidate.to_string(), bytes.clone());
        after.insert(candidate.to_string(), bytes);
        importers.insert(candidate.to_string());
    }
    let patch = render_range_patch(store, base, tip, &|path| judged.contains(path))?.patch;
    let files = parse_diff(&patch).map_err(|error| error.to_string())?;
    let result = preflight_with_importers(&files, &before, &after, &importers)
        .map_err(|error| error.to_string())?;
    let outcome: Outcome = serde_json::to_value(&result)
        .and_then(serde_json::from_value)
        .map_err(|error| error.to_string())?;
    let unjudged: BTreeSet<&str> = outcome
        .coverage
        .iter()
        .map(|note| note.file.as_str())
        .filter(|file| judged.contains(file) || importers.contains(*file))
        .collect();
    Ok(Preflight::Checked {
        unjudged: unjudged.len(),
        findings: outcome.findings,
        truncated,
    })
}
