use std::collections::{BTreeMap, HashMap};
use std::io::{BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::Arc;

use crate::bloom::{workspace_edges, BaseGraph, Fusion, Node, Replay, WeightedEdge};
use cairn_codec::objects::{ObjectStore, TreeEntryKind};
use serde::{Deserialize, Serialize};

use crate::context::{self, DocumentIndex, Documents};
use crate::facts::{
    extract, is_regular, limits, mentions_of, read_source, Extract, Family, FileFacts, Mentions,
    MAX_NAMES,
};
use crate::history;
use crate::identifiers::IdentifierIndex;
use crate::lexical::{is_indexed, FileCorpus};
use crate::manifests::{is_cargo, is_go, is_manifest, Layout, Manifests};
use crate::HISTORY_DAYS;

const FORMAT: u32 = 6;
const COMPRESSION: i32 = 3;

#[derive(Serialize, Deserialize)]
pub(crate) struct Stored {
    pub commit: String,
    pub files: BTreeMap<String, FileFacts>,
    pub manifests: Manifests,
    pub documents: Documents,
}

#[derive(Serialize, Deserialize)]
struct Header {
    format: u32,
    history_days: u32,
}

// WHY: decoding a replay re-derives its weights from every event, which costs more than
// everything else in a load, and only the next update needs it.
#[derive(Clone)]
pub(crate) enum History {
    Ready(Arc<Replay>),
    Encoded(Arc<Vec<u8>>),
}

impl History {
    pub fn replay(&self) -> Result<Arc<Replay>, String> {
        match self {
            Self::Ready(replay) => Ok(replay.clone()),
            Self::Encoded(bytes) => serde_json::from_slice(bytes)
                .map(Arc::new)
                .map_err(|error| format!("decoding the stored history: {error}")),
        }
    }
}

pub struct ImpactGraph {
    pub(crate) stored: Stored,
    pub(crate) base: BaseGraph,
    pub(crate) history: History,
    pub(crate) identifiers: IdentifierIndex,
    pub(crate) documents: DocumentIndex,
    pub(crate) corpus: FileCorpus,
    pub(crate) layout: Layout,
    pub(crate) importers: HashMap<String, Vec<String>>,
}

fn manifest_text(store: &ObjectStore, oid: &str) -> Result<String, String> {
    Ok(read_source(store, oid)?
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default())
}

fn wanted(path: &str) -> Option<Extract> {
    if Family::of(path).is_some() {
        Some(Extract::Everything)
    } else {
        is_indexed(path).then_some(Extract::Words)
    }
}

pub(crate) fn has_children(files: &BTreeMap<String, FileFacts>, dir: &str) -> bool {
    let prefix = format!("{dir}/");
    files
        .range(prefix.clone()..)
        .next()
        .is_some_and(|(path, _)| path.starts_with(&prefix))
}

pub(crate) fn node(path: &str, layout: &Layout) -> Node {
    Node {
        path: path.to_string(),
        crate_name: layout.crate_name(path),
    }
}

pub(crate) fn crate_edges<'a>(
    paths: impl IntoIterator<Item = &'a String>,
    layout: &Layout,
) -> Vec<WeightedEdge> {
    let nodes: Vec<Node> = paths
        .into_iter()
        .filter(|path| {
            is_cargo(path) || path.ends_with("src/lib.rs") || path.ends_with("src/main.rs")
        })
        .map(|path| Node {
            path: path.clone(),
            crate_name: None,
        })
        .collect();
    workspace_edges(&nodes, &layout.dependencies)
}

impl ImpactGraph {
    pub fn build(repo: &Path, commit: &str) -> Result<Self, String> {
        let store = ObjectStore::new(repo, None)?;
        let mut files = BTreeMap::new();
        let mut manifests = Manifests::new();
        for item in store
            .walk_commit(commit, "", &limits())
            .map_err(|error| error.to_string())?
        {
            if item.kind != TreeEntryKind::Blob || !is_regular(item.mode) {
                continue;
            }
            if is_manifest(&item.path) {
                manifests.insert(item.path.clone(), manifest_text(&store, &item.oid)?);
            }
            files.insert(
                item.path,
                FileFacts {
                    oid: item.oid,
                    ..FileFacts::default()
                },
            );
        }
        let documents = context::refresh_documents(&store, &files, None)?;
        let targets: Vec<_> = files
            .keys()
            .filter_map(|path| Some((path.clone(), wanted(path)?)))
            .collect();
        Self::settle(
            repo,
            commit,
            files,
            (manifests, documents),
            &targets,
            history::replayed(repo, commit)?,
            None,
        )
    }

    pub fn update(&self, repo: &Path, commit: &str) -> Result<Self, String> {
        let store = ObjectStore::new(repo, None)?;
        let changes = store
            .name_status(&self.stored.commit, commit, &limits())
            .map_err(|error| error.to_string())?;
        let mut files = self.stored.files.clone();
        let mut identifiers = self.identifiers.clone();
        let mut manifests = self.stored.manifests.clone();
        let mut targets = BTreeMap::new();
        let mut moved = Vec::new();
        let (mut cargo_changed, mut go_changed) = (false, false);
        for change in changes {
            let path = change.path;
            if let Some(facts) = self.stored.files.get(&path) {
                identifiers.remove(&path, facts);
            }
            cargo_changed |= is_cargo(&path);
            go_changed |= is_go(&path);
            let now = change
                .new_oid
                .filter(|_| change.new_mode.is_some_and(is_regular));
            match now {
                Some(oid) => {
                    if is_manifest(&path) {
                        manifests.insert(path.clone(), manifest_text(&store, &oid)?);
                    }
                    let facts = FileFacts {
                        oid,
                        ..FileFacts::default()
                    };
                    if files.insert(path.clone(), facts).is_none() {
                        moved.push(path.clone());
                    }
                    if let Some(wanted) = wanted(&path) {
                        targets.insert(path, wanted);
                    }
                }
                None => {
                    manifests.remove(&path);
                    if files.remove(&path).is_some() {
                        moved.push(path);
                    }
                }
            }
        }
        let mut mentions = mentions_of(
            moved.iter().map(String::as_str),
            &manifests,
            MAX_NAMES,
            |dir| has_children(&files, dir),
        );
        if cargo_changed {
            mentions.insert(Family::Rust, Mentions::Every);
        }
        if go_changed {
            mentions.insert(Family::Go, Mentions::Every);
        }
        for path in files.keys() {
            if let Some(mentions) = Family::of(path).and_then(|family| mentions.get(&family)) {
                targets
                    .entry(path.clone())
                    .or_insert_with(|| Extract::LinksIf(mentions.clone()));
            }
        }
        let targets: Vec<_> = targets.into_iter().collect();
        let documents = context::refresh_documents(&store, &files, Some(&self.stored))?;
        let replay = history::advanced(
            repo,
            self.history.replay()?.as_ref(),
            &self.stored.commit,
            commit,
        )?;
        Self::settle(
            repo,
            commit,
            files,
            (manifests, documents),
            &targets,
            replay,
            Some(identifiers),
        )
    }

    fn settle(
        repo: &Path,
        commit: &str,
        mut files: BTreeMap<String, FileFacts>,
        (manifests, documents): (Manifests, Documents),
        targets: &[(String, Extract)],
        replay: Replay,
        mut identifiers: Option<IdentifierIndex>,
    ) -> Result<Self, String> {
        let layout = Layout::new(&manifests);
        for extracted in extract(repo, &files, &manifests, &layout, targets)? {
            let facts = files
                .get_mut(&extracted.path)
                .ok_or_else(|| format!("extracted unknown file {}", extracted.path))?;
            facts.links = extracted.links;
            if let Some(words) = extracted.words {
                facts.words = words;
            }
            if let Some(names) = extracted.names {
                facts.symbols = names.symbols;
                facts.exported = names.exported;
                facts.references = names.references;
                if let Some(identifiers) = &mut identifiers {
                    identifiers.insert(&extracted.path, facts);
                }
            }
        }
        let stored = Stored {
            commit: commit.to_string(),
            files,
            manifests,
            documents,
        };
        Self::assemble_with_index(stored, Arc::new(replay), identifiers)
    }

    #[cfg(test)]
    pub(crate) fn assemble(stored: Stored, replay: Arc<Replay>) -> Result<Self, String> {
        Self::assemble_with_index(stored, replay, None)
    }

    fn assemble_with_index(
        stored: Stored,
        replay: Arc<Replay>,
        identifiers: Option<IdentifierIndex>,
    ) -> Result<Self, String> {
        let layout = Layout::new(&stored.manifests);
        let nodes = stored
            .files
            .keys()
            .map(|path| node(path, &layout))
            .collect();
        let mut edges = crate_edges(stored.files.keys(), &layout);
        for (path, facts) in &stored.files {
            edges.extend(facts.links.iter().flat_map(|link| link.weigh(path)));
        }
        let base = BaseGraph::build(nodes, edges, &replay, Fusion::default())
            .map_err(|error| error.to_string())?;
        Ok(Self::new(stored, base, History::Ready(replay), identifiers))
    }

    fn new(
        stored: Stored,
        base: BaseGraph,
        history: History,
        identifiers: Option<IdentifierIndex>,
    ) -> Self {
        let build_identifiers = identifiers.is_none();
        let mut identifiers = identifiers.unwrap_or_default();
        let mut importers: HashMap<String, Vec<String>> = HashMap::new();
        for (path, facts) in &stored.files {
            if build_identifiers {
                identifiers.insert(path, facts);
            }
            for link in &facts.links {
                let into = importers.entry(link.to.clone()).or_default();
                if into.last() != Some(path) {
                    into.push(path.clone());
                }
            }
        }
        let documents = context::index(&stored.documents);
        let corpus = FileCorpus::new(&stored.files);
        let layout = Layout::new(&stored.manifests);
        Self {
            layout,
            stored,
            documents,
            corpus,
            base,
            history,
            importers,
            identifiers,
        }
    }

    pub fn commit(&self) -> &str {
        &self.stored.commit
    }

    pub fn contains_code(&self, path: &str) -> bool {
        crate::is_code(path) && self.stored.files.contains_key(path)
    }

    pub fn file_count(&self) -> usize {
        self.stored.files.len()
    }

    pub fn save(&self, path: &Path) -> Result<(), String> {
        let failed = |error: std::io::Error| format!("writing {}: {error}", path.display());
        let dir = path
            .parent()
            .ok_or_else(|| format!("{} has no parent", path.display()))?;
        std::fs::create_dir_all(dir).map_err(failed)?;
        let mut file = tempfile::NamedTempFile::new_in(dir).map_err(failed)?;
        let mut encoder =
            zstd::Encoder::new(BufWriter::new(file.as_file_mut()), COMPRESSION).map_err(failed)?;
        let header = Header {
            format: FORMAT,
            history_days: HISTORY_DAYS,
        };
        let encoded = |error: serde_json::Error| format!("encoding {}: {error}", path.display());
        serde_json::to_writer(&mut encoder, &header).map_err(encoded)?;
        encoder.write_all(b"\n").map_err(failed)?;
        serde_json::to_writer(&mut encoder, &self.stored).map_err(encoded)?;
        encoder.write_all(b"\n").map_err(failed)?;
        serde_json::to_writer(&mut encoder, &self.base).map_err(encoded)?;
        encoder.write_all(b"\n").map_err(failed)?;
        match &self.history {
            History::Ready(replay) => {
                serde_json::to_writer(&mut encoder, replay.as_ref()).map_err(encoded)?
            }
            History::Encoded(bytes) => encoder.write_all(bytes).map_err(failed)?,
        }
        encoder
            .finish()
            .and_then(|mut writer| writer.flush())
            .map_err(failed)?;
        file.persist(path)
            .map_err(|error| failed(error.error))
            .map(|_| ())
    }

    pub fn load(path: &Path) -> Result<Self, String> {
        let failed = |error: std::io::Error| format!("reading {}: {error}", path.display());
        let file = std::fs::File::open(path).map_err(failed)?;
        let bytes = zstd::decode_all(BufReader::new(file)).map_err(failed)?;
        let unreadable = |error: serde_json::Error| format!("decoding {}: {error}", path.display());
        let mut parts = bytes.splitn(4, |byte| *byte == b'\n');
        let mut part = || parts.next().unwrap_or_default();
        let header: Header = serde_json::from_slice(part()).map_err(unreadable)?;
        if (header.format, header.history_days) != (FORMAT, HISTORY_DAYS) {
            return Err(format!(
                "{} has format {} over {} days, not format {FORMAT} over {HISTORY_DAYS}",
                path.display(),
                header.format,
                header.history_days
            ));
        }
        let stored: Stored = serde_json::from_slice(part()).map_err(unreadable)?;
        let base: BaseGraph = serde_json::from_slice(part()).map_err(unreadable)?;
        let history = History::Encoded(Arc::new(part().to_vec()));
        Ok(Self::new(stored, base, history, None))
    }
}
