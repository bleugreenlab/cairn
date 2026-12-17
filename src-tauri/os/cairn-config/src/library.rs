//! Nearest-first resolution of library items (tenet 1434).
//!
//! Every library kind with a bare address (`cairn://agents/<name>` and its
//! siblings) resolves through the one algorithm here, over three layers:
//!
//! 1. the selected project definitions root. For InTree, the checkout's
//!    `.cairn/<kind>/`, only once the operator has trusted the project; from
//!    then on every definition there is in force as it stands, whatever
//!    authority it carries, and the same trust puts the commands the project's
//!    `config.yaml` declares in force ([`trust::is_trusted`]). For Workspace, a
//!    committed store view's `<kind>/`, trusted by construction. Both retain
//!    the project's identity;
//! 2. the workspace's `<config_dir>/<kind>/`;
//! 3. installed packs, read where they are installed
//!    (`<config_dir>/packs/<id>/<kind>/`).
//!
//! Pack files are never copied out of their pack and never edited; a local
//! definition is a different file placed in front. Two packs defining the same
//! name with nothing local in front is refused rather than ordered, and a
//! pack's own version stays addressable as `cairn://packs/<pack>/<kind>/<name>`.
//!
//! Each kind's file layout and parsing stay with its loader, which hands this
//! module two closures: one that loads a name from a layer directory, and one
//! that enumerates a layer directory.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::pack::{self, PackItemKind};
use crate::ConfigResult;

/// The library kinds that resolve by bare name. The vocabulary is the
/// cairn:// grammar's, since a kind's plural is the `<kind>` segment of a pack
/// item address; what a kind means on disk is added here.
pub use cairn_uri::LibraryKind;

/// What a library kind means to the layers and to packs.
pub trait LibraryKindLayout {
    /// The pack manifest's word for this kind.
    fn pack_kind(self) -> PackItemKind;
    /// Where a definition named `name` lives inside a layer, for messages that
    /// tell someone which file to write.
    fn item_rel_path(self, name: &str) -> String;
}

impl LibraryKindLayout for LibraryKind {
    fn pack_kind(self) -> PackItemKind {
        match self {
            LibraryKind::Agent => PackItemKind::Agent,
            LibraryKind::Recipe => PackItemKind::Recipe,
            LibraryKind::Skill => PackItemKind::Skill,
            LibraryKind::Response => PackItemKind::Response,
            LibraryKind::Route => PackItemKind::Route,
            LibraryKind::Workflow => PackItemKind::Workflow,
        }
    }

    fn item_rel_path(self, name: &str) -> String {
        match self {
            LibraryKind::Agent | LibraryKind::Response => format!("{}/{name}.md", self.dir()),
            LibraryKind::Recipe | LibraryKind::Route => format!("{}/{name}.yaml", self.dir()),
            LibraryKind::Skill => format!("skills/{name}/SKILL.md"),
            LibraryKind::Workflow => format!("workflows/{name}/workflow.yaml"),
        }
    }
}

/// The library kind a pack manifest kind is, when it is one (an MCP server,
/// service, provider or credential is not).
pub fn library_kind_of(kind: PackItemKind) -> Option<LibraryKind> {
    LibraryKind::ALL.into_iter().find(|k| k.pack_kind() == kind)
}

/// Which layer a definition was read from.
///
/// Rendered `@` (the project), `~` (the workspace) or `pack:<id>`, the same
/// marks listings show. It serializes as that mark, with the project key
/// appended to `@` so it round-trips.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Origin {
    Project { key: String },
    Workspace,
    Pack { id: String },
}

impl Origin {
    pub fn is_project(&self) -> bool {
        matches!(self, Origin::Project { .. })
    }

    pub fn is_workspace(&self) -> bool {
        matches!(self, Origin::Workspace)
    }

    pub fn pack_id(&self) -> Option<&str> {
        match self {
            Origin::Pack { id } => Some(id),
            _ => None,
        }
    }

    /// The short mark listings show: `@`, `~` or `pack:<id>`.
    pub fn label(&self) -> String {
        match self {
            Origin::Project { .. } => "@".to_string(),
            Origin::Workspace => "~".to_string(),
            Origin::Pack { id } => format!("pack:{id}"),
        }
    }

    fn encode(&self) -> String {
        match self {
            Origin::Project { key } => format!("@{key}"),
            other => other.label(),
        }
    }

    fn decode(value: &str) -> Option<Self> {
        if value == "~" {
            return Some(Origin::Workspace);
        }
        if let Some(key) = value.strip_prefix('@') {
            return Some(Origin::Project {
                key: key.to_string(),
            });
        }
        value
            .strip_prefix("pack:")
            .filter(|id| !id.is_empty())
            .map(|id| Origin::Pack { id: id.to_string() })
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.label())
    }
}

impl Serialize for Origin {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.encode())
    }
}

impl<'de> Deserialize<'de> for Origin {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Origin::decode(&value)
            .ok_or_else(|| serde::de::Error::custom(format!("not a library origin: `{value}`")))
    }
}

/// A name as a reference names it: bare (resolved nearest-first) or pinned to
/// one pack's own version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LibraryRef {
    Bare(String),
    Pack { pack: String, name: String },
}

const PACK_ADDRESS_PREFIX: &str = "cairn://packs/";

impl LibraryRef {
    /// Read a reference to a `kind` item: a bare name, or
    /// `cairn://packs/<pack>/<kind>/<name>`, read by the cairn:// grammar. A
    /// pack address naming another kind is refused, since it can only be a
    /// mistake.
    pub fn parse(kind: LibraryKind, value: &str) -> Result<Self, String> {
        if !value.starts_with(PACK_ADDRESS_PREFIX) {
            return Ok(LibraryRef::Bare(value.to_string()));
        }
        match cairn_uri::parse_uri(value) {
            Some(cairn_uri::CairnResource::PackItem {
                pack_id,
                item_kind,
                name,
            }) => {
                if item_kind == kind {
                    Ok(LibraryRef::Pack {
                        pack: pack_id,
                        name,
                    })
                } else {
                    Err(format!("`{value}` names a {item_kind}, not a {kind}"))
                }
            }
            _ => Err(format!(
                "`{value}` is not a pack item address; the form is cairn://packs/<pack>/{}/<name>",
                kind.dir()
            )),
        }
    }

    pub fn name(&self) -> &str {
        match self {
            LibraryRef::Bare(name) => name,
            LibraryRef::Pack { name, .. } => name,
        }
    }
}

/// `cairn://packs/<pack>/<kind>/<name>`: one pack's own version of an item.
pub fn pack_item_uri(pack: &str, kind: LibraryKind, name: &str) -> String {
    cairn_uri::build_pack_item_uri(pack, kind, name)
}

/// What a definition carries that grants authority: tools, permissions,
/// hooks, executable scripts, model and account selection. Prose (prompts,
/// descriptions, templates, references) is deliberately excluded. Nothing
/// gates on it: it is what the operator is shown a project's definitions
/// grant when deciding whether to trust the project.
pub trait LibraryItem {
    /// The item's canonical id (the name a layer stores it under).
    fn library_id(&self) -> &str;
    /// Each authority-carrying field that is set, by its definition-file key.
    /// Empty when the definition carries no authority.
    fn authority(&self) -> Map<String, Value>;
}

/// Whether the operator has trusted a project's in-repo `.cairn/`: its library
/// definitions and the commands its `config.yaml` and `services/` declare.
/// Trust is the only gate: a trusted project's definitions and commands are in
/// force as they stand, including later changes to them, and an untrusted
/// project's are not (see [`trust::is_trusted`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProjectTrust {
    #[default]
    Untrusted,
    Trusted,
}

impl ProjectTrust {
    pub fn is_trusted(&self) -> bool {
        matches!(self, ProjectTrust::Trusted)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProjectLayer {
    pub key: String,
    /// The project's checkout identity, independent of where definitions live.
    pub path: PathBuf,
    /// The selected definitions directory, pinned to a committed view for Workspace.
    pub definitions_root: PathBuf,
    pub trust: ProjectTrust,
    /// `definitions_root` is a committed view, which always exists (empty
    /// for a commit that declares nothing). If it is gone, resolution is
    /// refused rather than read as declaring nothing, which would let a
    /// same-named workspace or pack definition stand in for the project's.
    /// A checkout's `.cairn/` is not pinned: its absence does mean nothing.
    pub pinned: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PackLayer {
    pub id: String,
    /// `<config_dir>/packs/<id>`: the pack's items sit beneath it at their
    /// source-relative paths.
    pub root: PathBuf,
    /// Items the user removed from this pack (tenet 1121). They stay on disk
    /// so restoring one is clearing the record, but never resolve.
    pub removed: BTreeSet<(LibraryKind, String)>,
}

/// The layers one resolution reads, nearest first.
#[derive(Debug, Clone, PartialEq)]
pub struct LibraryRoots {
    pub project: Option<ProjectLayer>,
    pub workspace: PathBuf,
    pub packs: Vec<PackLayer>,
}

/// The definition a name resolved to, where it came from, and what it hides.
#[derive(Debug, Clone)]
pub struct Resolved<T> {
    pub item: T,
    pub origin: Origin,
    pub shadows: Vec<Origin>,
}

/// Why a listed definition is or is not the one its name resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListedStatus {
    /// This is what the name resolves to.
    Active,
    /// A project definition skipped because the project is not trusted.
    Untrusted,
    /// Defined by several installed packs and nowhere locally. The name
    /// resolves to nothing.
    Collision { packs: Vec<String> },
}

impl ListedStatus {
    pub fn is_active(&self) -> bool {
        matches!(self, ListedStatus::Active)
    }

    /// A stable word for the status, for DTOs.
    pub fn as_str(&self) -> &'static str {
        match self {
            ListedStatus::Active => "active",
            ListedStatus::Untrusted => "untrusted",
            ListedStatus::Collision { .. } => "collision",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Listed<T> {
    pub name: String,
    pub entry: ConfigResult<T>,
    pub origin: Origin,
    pub shadows: Vec<Origin>,
    pub status: ListedStatus,
}

/// The listing mark for one row: the origin, then what it shadows or why it
/// is not used (`~, shadows pack:core`, `@, untrusted: skipped`).
pub fn origin_label(origin: &Origin, shadows: &[Origin], status: &ListedStatus) -> String {
    match status {
        ListedStatus::Active if shadows.is_empty() => origin.label(),
        ListedStatus::Active => format!(
            "{}, shadows {}",
            origin.label(),
            shadows
                .iter()
                .map(Origin::label)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        ListedStatus::Untrusted => format!("{}, untrusted: skipped", origin.label()),
        ListedStatus::Collision { packs } => format!(
            "refused: defined by {}",
            packs
                .iter()
                .map(|p| format!("pack:{p}"))
                .collect::<Vec<_>>()
                .join(" and ")
        ),
    }
}

impl<T> Listed<T> {
    pub fn origin_label(&self) -> String {
        origin_label(&self.origin, &self.shadows, &self.status)
    }

    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> Listed<U> {
        Listed {
            name: self.name,
            entry: match self.entry {
                ConfigResult::Ok(item) => ConfigResult::Ok(f(item)),
                ConfigResult::Err { path, error } => ConfigResult::Err { path, error },
            },
            origin: self.origin,
            shadows: self.shadows,
            status: self.status,
        }
    }
}

/// The definitions in force, in the shape loaders returned before resolution
/// had layers: one entry per name.
pub fn active<T>(listed: Vec<Listed<T>>) -> Vec<ConfigResult<T>> {
    listed
        .into_iter()
        .filter(|row| row.status.is_active())
        .map(|row| row.entry)
        .collect()
}

/// Why a name did not resolve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveError {
    NotFound {
        kind: LibraryKind,
        name: String,
    },
    /// No pack named by a pack address is installed.
    PackNotInstalled {
        kind: LibraryKind,
        pack: String,
        name: String,
    },
    Collision {
        kind: LibraryKind,
        name: String,
        packs: Vec<String>,
    },
    Untrusted {
        kind: LibraryKind,
        name: String,
        project: String,
        path: String,
    },
    Removed {
        kind: LibraryKind,
        pack: String,
        name: String,
    },
    /// The definition in force does not load. `origin` is the layer it was
    /// read from, when it came from one.
    Invalid {
        path: PathBuf,
        error: String,
        origin: Option<Origin>,
    },
}

impl ResolveError {
    pub fn is_not_found(&self) -> bool {
        matches!(self, ResolveError::NotFound { .. })
    }
}

/// "tools", "tools and models", "tools, models and hooks".
fn and_list(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

fn count_word(n: usize) -> String {
    match n {
        2 => "two".into(),
        3 => "three".into(),
        4 => "four".into(),
        n => n.to_string(),
    }
}

/// Where the operator trusts a project's `.cairn/`: the top of that project's
/// own settings page.
pub const TRUST_SETTINGS_PLACE: &str = "Settings → Project";

/// Why a command the untrusted project at `path` declares in its `.cairn/`
/// (`what`, such as "its setup commands") did not run. Every refusal the gate
/// leaves says this, so the operator learns the one place that changes it.
pub fn untrusted_config_reason(path: &Path, what: &str) -> String {
    format!(
        "{what} did not run: the project at {} has not been trusted on this install, and trust covers its .cairn/config.yaml and .cairn/services as well as its definitions. The operator trusts it in {TRUST_SETTINGS_PLACE}.",
        path.display()
    )
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ResolveError::NotFound { kind, name } => write!(f, "{kind} `{name}` not found"),
            ResolveError::PackNotInstalled { kind, pack, name } => write!(
                f,
                "{} names pack {pack}, which is not installed",
                pack_item_uri(pack, *kind, name)
            ),
            ResolveError::Collision { kind, name, packs } => {
                let addresses: Vec<String> = packs
                    .iter()
                    .map(|pack| pack_item_uri(pack, *kind, name))
                    .collect();
                write!(
                    f,
                    "{kind} `{name}` is defined by {} installed packs and nowhere locally: {}. Define ~/.cairn/{}, or name one of those addresses.",
                    count_word(packs.len()),
                    and_list(&addresses),
                    kind.item_rel_path(name)
                )
            }
            ResolveError::Untrusted {
                kind,
                name,
                project,
                path,
            } => write!(
                f,
                "{kind} `{name}` is defined only in project {project} ({path}), which has not been trusted on this install. The operator trusts it in {TRUST_SETTINGS_PLACE}."
            ),
            ResolveError::Removed { kind, pack, name } => write!(
                f,
                "{} was removed from pack {pack}; restore it from the Library.",
                pack_item_uri(pack, *kind, name)
            ),
            ResolveError::Invalid { error, .. } => f.write_str(error),
        }
    }
}

impl From<ResolveError> for String {
    fn from(error: ResolveError) -> Self {
        error.to_string()
    }
}

/// The refusal for a change to a pack's own item beyond its pins.
pub fn pack_edit_refusal(kind: LibraryKind, name: &str, pack: &str) -> String {
    format!(
        "{kind} `{name}` resolves to pack {pack} ({}), and pack items are never edited; write cairn://{}/{name} with layer:\"workspace\" (or \"project\") to define one in front of it",
        pack_item_uri(pack, kind, name),
        kind.dir()
    )
}

/// Remove the definition of `name` that resolved from `origin`, whose file or
/// package directory is `path`.
///
/// A workspace or project definition is deleted outright; nothing else is
/// recorded, so whatever it shadowed resolves in its place. A pack's own item
/// is recorded as removed from that pack (tenet 1121) and stays on disk, so
/// restoring it is clearing the record. Returns the path that changed: the
/// deleted file or directory, or the pack's lock.
pub fn remove_definition(
    roots: &LibraryRoots,
    kind: LibraryKind,
    name: &str,
    origin: &Origin,
    path: &Path,
) -> Result<PathBuf, String> {
    match origin {
        Origin::Pack { id } => pack::lock::record_removal_from(
            &cairn_platform::services::RealFileSystem,
            &roots.workspace,
            id,
            kind.pack_kind(),
            name,
        ),
        Origin::Project { .. } | Origin::Workspace => {
            if path.is_dir() {
                std::fs::remove_dir_all(path)
            } else {
                std::fs::remove_file(path)
            }
            .map_err(|e| {
                format!(
                    "Failed to delete {kind} `{name}` at {}: {e}",
                    path.display()
                )
            })?;
            Ok(path.to_path_buf())
        }
    }
}

impl LibraryRoots {
    /// The workspace at `config_dir` and the packs installed in it, with no
    /// project.
    pub fn workspace(config_dir: impl AsRef<Path>) -> Self {
        let config_dir = config_dir.as_ref();
        LibraryRoots {
            project: None,
            workspace: config_dir.to_path_buf(),
            packs: pack_layers(config_dir),
        }
    }

    pub fn with_project(mut self, project: ProjectLayer) -> Self {
        self.project = Some(project);
        self
    }

    /// An explicitly InTree fixture. Production callers must resolve the owning
    /// project's selected source before constructing its library layer.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn at(config_dir: impl AsRef<Path>, project_path: Option<impl AsRef<Path>>) -> Self {
        let roots = Self::workspace(config_dir);
        match project_path {
            Some(path) => {
                let path = path.as_ref();
                let identity = trust::project_layer(path);
                roots.with_project(crate::project_source::library_root(
                    &crate::project_source::ProjectConfigSource::InTree { checkout: path },
                    &identity.key,
                    path,
                ))
            }
            None => roots,
        }
    }

    fn project_dir(&self, kind: LibraryKind) -> Option<PathBuf> {
        self.project
            .as_ref()
            .map(|p| p.definitions_root.join(kind.dir()))
    }

    /// The directory a writer puts `kind` in for a definite layer. A pack is
    /// never written to, so it has none; nor does a project the roots lack.
    pub fn layer_dir(&self, kind: LibraryKind, origin: &Origin) -> Option<PathBuf> {
        match origin {
            Origin::Project { .. } => self.project_dir(kind),
            Origin::Workspace => Some(self.workspace.join(kind.dir())),
            Origin::Pack { .. } => None,
        }
    }

    /// The refusal for a pinned project view that is gone.
    fn missing_pinned_view(&self) -> Option<ResolveError> {
        let project = self.project.as_ref().filter(|p| p.pinned)?;
        (!project.definitions_root.is_dir()).then(|| ResolveError::Invalid {
            path: project.definitions_root.clone(),
            error: "the project's committed configuration view is missing; nothing is resolved \
                    from other layers in its place. Reload the project's configuration."
                .into(),
            origin: self.project_origin(),
        })
    }

    pub fn project_origin(&self) -> Option<Origin> {
        self.project
            .as_ref()
            .map(|p| Origin::Project { key: p.key.clone() })
    }

    pub fn pack(&self, id: &str) -> Option<&PackLayer> {
        self.packs.iter().find(|p| p.id == id)
    }

    /// A path inside the project as messages show it (`.cairn/agents/x.md`).
    fn project_relative(&self, path: &Path) -> String {
        self.project
            .as_ref()
            .and_then(|p| {
                path.strip_prefix(&p.path)
                    .or_else(|_| path.strip_prefix(&p.definitions_root))
                    .ok()
            })
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/")
    }

    /// The project's trust gate for one of its definitions: refused by name
    /// while the project is untrusted. `path` is the definition's file.
    fn project_gate(&self, kind: LibraryKind, name: &str, path: &Path) -> Result<(), ResolveError> {
        let Some(project) = &self.project else {
            return Ok(());
        };
        if !project.trust.is_trusted() {
            return Err(ResolveError::Untrusted {
                kind,
                name: name.to_string(),
                project: project.key.clone(),
                path: self.project_relative(path),
            });
        }
        Ok(())
    }

    /// Why `item`, a definition of `kind` in this project's layer, is not in
    /// force: the refusal a read of it gives. `None` when it is in force, or
    /// when the roots have no project. For a writer that just put the
    /// definition there, so the act itself says what the read would.
    pub fn not_in_force<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        item: &T,
    ) -> Option<ResolveError> {
        let root = &self.project.as_ref()?.definitions_root;
        let name = item.library_id();
        self.project_gate(kind, name, &root.join(kind.item_rel_path(name)))
            .err()
    }

    /// Resolve `name` in one layer only: the project (behind its trust gate,
    /// so an untrusted project's definition is refused by name), the
    /// workspace, or one pack. For a caller that asserted where the item
    /// lives, such as `cairn://p/<key>/agents/<name>`.
    pub fn resolve_in<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        layer: &Origin,
        name: &str,
        load: impl Fn(&Path, &str, &Origin) -> Option<ConfigResult<T>>,
    ) -> Result<Resolved<T>, ResolveError> {
        self.in_layer(kind, layer, name, load, true)
    }

    /// The definition of `name` in one layer as it stands on disk, in force
    /// or not: what a write addressed to that layer edits. Nothing that runs
    /// a definition reads through this; [`Self::resolve_in`] is the gated
    /// read.
    pub fn find_in<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        layer: &Origin,
        name: &str,
        load: impl Fn(&Path, &str, &Origin) -> Option<ConfigResult<T>>,
    ) -> Result<Resolved<T>, ResolveError> {
        self.in_layer(kind, layer, name, load, false)
    }

    fn in_layer<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        layer: &Origin,
        name: &str,
        load: impl Fn(&Path, &str, &Origin) -> Option<ConfigResult<T>>,
        gated: bool,
    ) -> Result<Resolved<T>, ResolveError> {
        // Whatever layer is asked for: these roots no longer hold what the
        // project's snapshot committed, so nothing is answered from them.
        if let Some(missing) = self.missing_pinned_view() {
            return Err(missing);
        }
        let not_found = || ResolveError::NotFound {
            kind,
            name: name.to_string(),
        };
        let into = |origin: Origin, entry: ConfigResult<T>| match entry {
            ConfigResult::Ok(item) => Ok(Resolved {
                item,
                origin,
                shadows: Vec::new(),
            }),
            ConfigResult::Err { path, error } => Err(ResolveError::Invalid {
                path,
                error,
                origin: Some(origin),
            }),
        };
        match layer {
            Origin::Pack { id } => self.resolve(
                kind,
                &LibraryRef::Pack {
                    pack: id.clone(),
                    name: name.to_string(),
                },
                load,
            ),
            Origin::Workspace => {
                let entry =
                    load(&self.workspace.join(kind.dir()), name, layer).ok_or_else(not_found)?;
                into(Origin::Workspace, entry)
            }
            Origin::Project { .. } => {
                let (Some(dir), Some(origin)) = (self.project_dir(kind), self.project_origin())
                else {
                    return Err(not_found());
                };
                let entry = load(&dir, name, &origin).ok_or_else(not_found)?;
                if gated {
                    let path = entry_path(&entry, &dir, kind, name);
                    self.project_gate(kind, name, &path)?;
                }
                into(origin, entry)
            }
        }
    }

    /// Resolve one reference nearest-first. `load(dir, name, origin)` reads
    /// `name` from one layer's kind directory, returning `None` when that
    /// layer does not define it.
    pub fn resolve<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        reference: &LibraryRef,
        load: impl Fn(&Path, &str, &Origin) -> Option<ConfigResult<T>>,
    ) -> Result<Resolved<T>, ResolveError> {
        let into_item = |entry: ConfigResult<T>, origin: &Origin| match entry {
            ConfigResult::Ok(item) => Ok(item),
            ConfigResult::Err { path, error } => Err(ResolveError::Invalid {
                path,
                error,
                origin: Some(origin.clone()),
            }),
        };
        // Pack-qualified references included: these roots no longer hold
        // what the project's snapshot committed.
        if let Some(missing) = self.missing_pinned_view() {
            return Err(missing);
        }
        let name = match reference {
            LibraryRef::Pack { pack, name } => {
                let Some(layer) = self.pack(pack) else {
                    return Err(ResolveError::PackNotInstalled {
                        kind,
                        pack: pack.clone(),
                        name: name.clone(),
                    });
                };
                if layer.removed.contains(&(kind, name.clone())) {
                    return Err(ResolveError::Removed {
                        kind,
                        pack: pack.clone(),
                        name: name.clone(),
                    });
                }
                let origin = Origin::Pack { id: pack.clone() };
                return match load(&layer.root.join(kind.dir()), name, &origin) {
                    Some(entry) => Ok(Resolved {
                        item: into_item(entry, &origin)?,
                        origin,
                        shadows: Vec::new(),
                    }),
                    None => Err(ResolveError::NotFound {
                        kind,
                        name: pack_item_uri(pack, kind, name),
                    }),
                };
            }
            LibraryRef::Bare(name) => name,
        };

        let mut found: Option<(Origin, ConfigResult<T>)> = None;
        let mut shadows = Vec::new();
        let mut untrusted: Option<String> = None;

        if let (Some(dir), Some(origin)) = (self.project_dir(kind), self.project_origin()) {
            if let Some(entry) = load(&dir, name, &origin) {
                let path = entry_path(&entry, &dir, kind, name);
                match self.project_gate(kind, name, &path) {
                    Ok(()) => found = Some((origin, entry)),
                    // An untrusted project is skipped: a nearer-first miss
                    // falls through to the workspace and packs, and is
                    // refused by name only when nothing else defines it.
                    Err(ResolveError::Untrusted { path, .. }) => untrusted = Some(path),
                    Err(error) => return Err(error),
                }
            }
        }

        let workspace = Origin::Workspace;
        if let Some(entry) = load(&self.workspace.join(kind.dir()), name, &workspace) {
            if found.is_none() {
                found = Some((workspace, entry));
            } else {
                shadows.push(workspace);
            }
        }

        let mut pack_hits = Vec::new();
        for layer in &self.packs {
            let origin = Origin::Pack {
                id: layer.id.clone(),
            };
            if let Some(entry) = load(&layer.root.join(kind.dir()), name, &origin) {
                if layer.removed.contains(&(kind, entry_name(&entry, name))) {
                    continue;
                }
                pack_hits.push((origin, entry));
            }
        }
        if found.is_some() {
            shadows.extend(pack_hits.into_iter().map(|(origin, _)| origin));
        } else if pack_hits.len() > 1 {
            return Err(ResolveError::Collision {
                kind,
                name: name.clone(),
                packs: pack_hits
                    .into_iter()
                    .filter_map(|(origin, _)| origin.pack_id().map(str::to_string))
                    .collect(),
            });
        } else {
            found = pack_hits.pop();
        }

        match found {
            Some((origin, entry)) => Ok(Resolved {
                item: into_item(entry, &origin)?,
                origin,
                shadows,
            }),
            None => match (untrusted, &self.project) {
                (Some(path), Some(project)) => Err(ResolveError::Untrusted {
                    kind,
                    name: name.clone(),
                    project: project.key.clone(),
                    path,
                }),
                _ => Err(ResolveError::NotFound {
                    kind,
                    name: name.clone(),
                }),
            },
        }
    }

    /// Every definition of `kind` across the layers: one row per name in
    /// force, plus a row for each project definition that is not and each
    /// name refused for a collision. `enumerate` lists one layer's kind
    /// directory as `(name, entry)` pairs.
    pub fn list<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        enumerate: impl Fn(&Path, &Origin) -> Result<Vec<(String, ConfigResult<T>)>, String>,
    ) -> Result<Vec<Listed<T>>, String> {
        if let Some(ResolveError::Invalid { path, error, .. }) = self.missing_pinned_view() {
            return Err(format!("{}: {error}", path.display()));
        }
        let mut project: BTreeMap<String, ConfigResult<T>> = BTreeMap::new();
        if let (Some(origin), Some(dir)) = (self.project_origin(), self.project_dir(kind)) {
            if dir.is_dir() {
                for (name, entry) in enumerate(&dir, &origin)? {
                    project.entry(name).or_insert(entry);
                }
            }
        }
        let mut workspace: BTreeMap<String, ConfigResult<T>> = BTreeMap::new();
        let workspace_dir = self.workspace.join(kind.dir());
        if workspace_dir.is_dir() {
            for (name, entry) in enumerate(&workspace_dir, &Origin::Workspace)? {
                workspace.entry(name).or_insert(entry);
            }
        }
        let mut packs: BTreeMap<String, Vec<(Origin, ConfigResult<T>)>> = BTreeMap::new();
        for layer in &self.packs {
            let dir = layer.root.join(kind.dir());
            if !dir.is_dir() {
                continue;
            }
            let origin = Origin::Pack {
                id: layer.id.clone(),
            };
            for (name, entry) in enumerate(&dir, &origin)? {
                if layer.removed.contains(&(kind, name.clone())) {
                    continue;
                }
                packs.entry(name).or_default().push((origin.clone(), entry));
            }
        }

        let names: BTreeSet<String> = project
            .keys()
            .chain(workspace.keys())
            .chain(packs.keys())
            .cloned()
            .collect();
        let trusted = self.project.as_ref().is_some_and(|p| p.trust.is_trusted());
        let project_origin = self.project_origin();

        let mut rows = Vec::new();
        for name in names {
            let mut in_force: Option<(Origin, ConfigResult<T>)> = None;
            let mut shadows = Vec::new();

            if let (Some(entry), Some(origin)) = (project.remove(&name), &project_origin) {
                if !trusted {
                    rows.push(Listed {
                        name: name.clone(),
                        entry,
                        origin: origin.clone(),
                        shadows: Vec::new(),
                        status: ListedStatus::Untrusted,
                    });
                } else {
                    in_force = Some((origin.clone(), entry));
                }
            }

            if let Some(entry) = workspace.remove(&name) {
                if in_force.is_none() {
                    in_force = Some((Origin::Workspace, entry));
                } else {
                    shadows.push(Origin::Workspace);
                }
            }

            let mut hits = packs.remove(&name).unwrap_or_default();
            if in_force.is_some() {
                shadows.extend(hits.into_iter().map(|(origin, _)| origin));
            } else if hits.len() > 1 {
                let ids: Vec<String> = hits
                    .iter()
                    .filter_map(|(origin, _)| origin.pack_id().map(str::to_string))
                    .collect();
                let (origin, entry) = hits.remove(0);
                rows.push(Listed {
                    name,
                    entry,
                    origin,
                    shadows: Vec::new(),
                    status: ListedStatus::Collision { packs: ids },
                });
                continue;
            } else {
                in_force = hits.pop();
            }

            if let Some((origin, entry)) = in_force {
                rows.push(Listed {
                    name,
                    entry,
                    origin,
                    shadows,
                    status: ListedStatus::Active,
                });
            }
        }
        Ok(rows)
    }
}

/// The file an entry was loaded from, for messages.
fn entry_path<T>(entry: &ConfigResult<T>, dir: &Path, kind: LibraryKind, name: &str) -> PathBuf {
    match entry {
        ConfigResult::Err { path, .. } => path.clone(),
        ConfigResult::Ok(_) => dir.parent().unwrap_or(dir).join(kind.item_rel_path(name)),
    }
}

fn entry_name<T: LibraryItem>(entry: &ConfigResult<T>, requested: &str) -> String {
    match entry {
        ConfigResult::Ok(item) => item.library_id().to_string(),
        ConfigResult::Err { .. } => requested.to_string(),
    }
}

/// The pack layers installed in `config_dir`, sorted by id.
pub fn pack_layers(config_dir: &Path) -> Vec<PackLayer> {
    pack::installed_packs(config_dir)
        .into_iter()
        .filter(|lock| !pack::lock::is_uninstalled(config_dir, &lock.id))
        .map(|lock| PackLayer {
            root: pack::lock::pack_dir(config_dir, &lock.id),
            removed: lock
                .removed
                .iter()
                .filter_map(|item| library_kind_of(item.kind).map(|kind| (kind, item.id.clone())))
                .collect(),
            id: lock.id,
        })
        .collect()
}

/// Every path whose metadata moves when what [`LibraryRoots::list`] would read
/// for `kind` moves, under the explicitly selected definition roots.
///
/// That is each layer's kind directory (project, workspace, and every pack
/// directory present), its entries, and each entry directory's own entries (a
/// skill's `SKILL.md`, a workflow's `workflow.yaml`), plus the pack install
/// records that decide which pack layers exist ([`pack_install_inputs`]). A
/// directory's own stamp moves when an entry is added, removed or renamed; an
/// entry's moves when it is rewritten. So a value derived from a listing can be
/// kept until one of these stamps changes (`crate::file_memo`) rather than
/// reading and parsing every definition again, and an edit made outside the
/// process, by hand or by `git`, is seen as surely as one made through it.
///
/// Project trust is not a file, so it is not among these: a cache of a listing
/// keys by it instead. The list is sorted, so two calls over an unchanged tree
/// return the same paths in the same order.
pub fn list_inputs(roots: &LibraryRoots, kind: LibraryKind) -> Vec<PathBuf> {
    let (mut inputs, _) = pack_inputs(&roots.workspace);
    let mut layers: Vec<PathBuf> = roots
        .project
        .as_ref()
        .map(|project| project.definitions_root.join(kind.dir()))
        .into_iter()
        .collect();
    layers.push(roots.workspace.join(kind.dir()));
    layers.extend(roots.packs.iter().map(|pack| pack.root.join(kind.dir())));
    for layer in layers {
        inputs.push(layer.clone());
        for entry in sorted_entries(&layer) {
            let nested = entry.is_dir();
            inputs.push(entry.clone());
            if nested {
                inputs.extend(sorted_entries(&entry));
            }
        }
    }
    inputs
}

/// The paths that decide which packs are installed in `config_dir` and what
/// each one removed: the packs directory, and each pack's install lock and
/// uninstall marker. What [`pack_layers`] and the pack ownership index read.
pub fn pack_install_inputs(config_dir: &Path) -> Vec<PathBuf> {
    pack_inputs(config_dir).0
}

fn pack_inputs(config_dir: &Path) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let root = config_dir.join(pack::lock::PACKS_DIR);
    let mut inputs = vec![root.clone()];
    let mut pack_dirs = Vec::new();
    for dir in sorted_entries(&root).into_iter().filter(|dir| dir.is_dir()) {
        let Some(id) = dir.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        inputs.push(pack::lock::lock_path(config_dir, id));
        inputs.push(pack::lock::uninstall_marker_path(config_dir, id));
        pack_dirs.push(dir);
    }
    (inputs, pack_dirs)
}

fn sorted_entries(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|entry| entry.path()).collect();
    paths.sort();
    paths
}

/// The operator's trust decisions, keyed by project checkout path.
///
/// One fact answers for the whole in-repo `.cairn/`: the project layer of the
/// library resolver, and every place that runs a command the checkout's
/// `config.yaml` or `services/` declares (setup commands, checks, terminal
/// shortcuts, approved commands, MCP servers, regeneration rules, project
/// services). Each such place asks [`is_trusted`] with the project's primary
/// checkout, never a worktree, which this registry does not know.
///
/// cairn-core is the only writer: it loads every project's record at startup
/// and rewrites a project's entry in the same call that grants or revokes
/// trust, or that creates, repoints or deletes the project, so a
/// revocation is in force at the next resolution. A path with no entry
/// resolves as untrusted.
pub mod trust {
    use super::*;
    use std::sync::{OnceLock, RwLock};

    #[derive(Debug, Clone)]
    struct Entry {
        key: String,
        trust: ProjectTrust,
        /// The store a refresh read this entry from; `None` for [`set`].
        source: Option<String>,
    }

    fn registry() -> &'static RwLock<BTreeMap<PathBuf, Entry>> {
        static REGISTRY: OnceLock<RwLock<BTreeMap<PathBuf, Entry>>> = OnceLock::new();
        REGISTRY.get_or_init(|| RwLock::new(BTreeMap::new()))
    }

    /// Record (or replace) the trust for the project checked out at `path`.
    pub fn set(path: &Path, key: &str, trust: ProjectTrust) {
        let mut map = registry().write().unwrap_or_else(|e| e.into_inner());
        map.insert(
            path.to_path_buf(),
            Entry {
                key: key.to_string(),
                trust,
                source: None,
            },
        );
    }

    /// Replace everything a refresh of `source` recorded with `entries`: the
    /// runner's refresh reads every project and every trust record in its store
    /// at once, so a project that was removed or moved leaves nothing behind.
    /// Entries from another source are kept, which lets several stores (tests,
    /// chiefly) share the process.
    pub fn replace_all(
        source: &str,
        entries: impl IntoIterator<Item = (PathBuf, String, ProjectTrust)>,
    ) {
        let mut map = registry().write().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, entry| entry.source.as_deref() != Some(source));
        for (path, key, trust) in entries {
            map.insert(
                path,
                Entry {
                    key,
                    trust,
                    source: Some(source.to_string()),
                },
            );
        }
    }

    /// Forget the project checked out at `path`.
    pub fn remove(path: &Path) {
        registry()
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(path);
    }

    /// Whether the project checked out at `path` is trusted, so that what its
    /// `.cairn/` declares is in force. A path nothing recorded is untrusted.
    pub fn is_trusted(path: &Path) -> bool {
        project_layer(path).trust.is_trusted()
    }

    /// The project layer for `path`: its recorded key and trust, or untrusted
    /// under the directory's own name when nothing is recorded.
    pub fn project_layer(path: &Path) -> ProjectLayer {
        let map = registry().read().unwrap_or_else(|e| e.into_inner());
        let entry = map.get(path).cloned().or_else(|| {
            let canonical = path.canonicalize().ok()?;
            map.iter()
                .find(|(known, _)| known.canonicalize().ok().as_deref() == Some(&canonical))
                .map(|(_, entry)| entry.clone())
        });
        match entry {
            Some(entry) => ProjectLayer {
                key: entry.key,
                path: path.to_path_buf(),
                definitions_root: crate::project_source::library_dir(path),
                trust: entry.trust,
                pinned: false,
            },
            None => ProjectLayer {
                key: path
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                path: path.to_path_buf(),
                definitions_root: crate::project_source::library_dir(path),
                trust: ProjectTrust::Untrusted,
                pinned: false,
            },
        }
    }
}

/// Fixtures that place definitions in a layer the way the loaders expect, so
/// no test hand-joins a layer path.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_support {
    use super::*;

    /// The directory holding a project's kind directories (`<project>/.cairn`).
    pub fn project_root(project: &Path) -> PathBuf {
        crate::project_source::library_dir(project)
    }

    /// The directory holding a pack's kind directories
    /// (`<workspace>/packs/<id>`).
    pub fn pack_root(workspace: &Path, pack_id: &str) -> PathBuf {
        pack::lock::pack_dir(workspace, pack_id)
    }

    /// Write `body` as the definition of `name` in the layer rooted at
    /// `layer_root` (the workspace, [`project_root`] or [`pack_root`]),
    /// returning its path.
    pub fn write_item(layer_root: &Path, kind: LibraryKind, name: &str, body: &str) -> PathBuf {
        let path = layer_root.join(kind.item_rel_path(name));
        std::fs::create_dir_all(path.parent().expect("item paths have a parent")).unwrap();
        std::fs::write(&path, body).unwrap();
        path
    }

    /// Record a minimal install lock for `pack_id`, so its directory is read
    /// as a pack layer, with `removed` recorded as the user's removals.
    pub fn install_pack_lock(workspace: &Path, pack_id: &str, removed: &[(LibraryKind, &str)]) {
        let manifest = pack::PackManifest {
            id: pack_id.to_string(),
            name: pack_id.to_string(),
            version: "1.0.0".into(),
            description: String::new(),
            author: None,
            homepage: None,
            license: None,
            keywords: vec![],
            default: false,
            retired: vec![],
            services: vec![],
            format: pack::PackFormat::Cairn,
            notes: vec![],
            root: PathBuf::new(),
        };
        let mut lock = pack::PackLock::new(
            &manifest,
            String::new(),
            pack::PackSource::bundled(pack::PackFormat::Cairn),
            vec![],
        );
        lock.removed = removed
            .iter()
            .map(|(kind, id)| pack::PackItem::file(kind.pack_kind(), *id, kind.item_rel_path(id)))
            .collect();
        pack::lock::write_lock(&cairn_platform::services::RealFileSystem, workspace, &lock)
            .unwrap();
    }

    pub fn project(path: &Path, key: &str, trust: ProjectTrust) -> ProjectLayer {
        ProjectLayer {
            key: key.to_string(),
            path: path.to_path_buf(),
            definitions_root: crate::project_source::library_dir(path),
            trust,
            pinned: false,
        }
    }
}

#[cfg(test)]
mod tests;
