use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

use crate::pack::{self, PackItemKind};
use crate::ConfigResult;

pub use cairn_uri::LibraryKind;

pub trait LibraryKindLayout {
    fn pack_kind(self) -> PackItemKind;
    fn item_rel_path(self, name: &str) -> String;
    fn package_file(self) -> Option<&'static str>;
    fn file_definition_name(self, file_name: &str) -> Option<&str>;
}

impl LibraryKindLayout for LibraryKind {
    fn pack_kind(self) -> PackItemKind {
        match self {
            LibraryKind::Addon => PackItemKind::Addon,
            LibraryKind::Agent => PackItemKind::Agent,
            LibraryKind::Skill => PackItemKind::Skill,
            LibraryKind::Response => PackItemKind::Response,
            LibraryKind::Route => PackItemKind::Route,
            LibraryKind::Workflow => PackItemKind::Workflow,
        }
    }

    fn item_rel_path(self, name: &str) -> String {
        match self {
            LibraryKind::Addon | LibraryKind::Agent | LibraryKind::Response => {
                format!("{}/{name}.md", self.dir())
            }
            LibraryKind::Route => format!("{}/{name}.yaml", self.dir()),
            LibraryKind::Skill => format!("skills/{name}/SKILL.md"),
            LibraryKind::Workflow => format!("workflows/{name}/workflow.yaml"),
        }
    }

    fn package_file(self) -> Option<&'static str> {
        match self {
            LibraryKind::Skill => Some("SKILL.md"),
            LibraryKind::Workflow => Some("workflow.yaml"),
            _ => None,
        }
    }

    fn file_definition_name(self, file_name: &str) -> Option<&str> {
        let (stem, extension) = file_name.rsplit_once('.')?;
        let defines = match self {
            LibraryKind::Addon
            | LibraryKind::Agent
            | LibraryKind::Response
            | LibraryKind::Skill => extension == "md",
            LibraryKind::Route => extension == "yaml",
            LibraryKind::Workflow => false,
        };
        (defines && !stem.is_empty()).then_some(stem)
    }
}

pub fn library_kind_of(kind: PackItemKind) -> Option<LibraryKind> {
    LibraryKind::ALL.into_iter().find(|k| k.pack_kind() == kind)
}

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

    pub fn label(&self) -> String {
        match self {
            Origin::Project { .. } => "@".to_string(),
            Origin::Workspace => "~".to_string(),
            Origin::Pack { id } => format!("pack:{id}"),
        }
    }

    pub fn place(&self) -> String {
        match self {
            Origin::Project { key } => format!("project {key}"),
            Origin::Workspace => "the workspace".to_string(),
            Origin::Pack { id } => format!("pack {id}"),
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LibraryRef {
    Bare(String),
    Workspace(String),
    Pack { pack: String, name: String },
}

const PACK_ADDRESS_PREFIX: &str = "cairn://packs/";
const WORKSPACE_PREFIX: &str = "workspace:";

impl LibraryRef {
    pub fn parse(kind: LibraryKind, value: &str) -> Result<Self, String> {
        if let Some(name) = value.strip_prefix(WORKSPACE_PREFIX) {
            return if name.is_empty() {
                Err(format!(
                    "`{value}` names no {kind}; the form is {WORKSPACE_PREFIX}<name>"
                ))
            } else {
                Ok(LibraryRef::Workspace(name.to_string()))
            };
        }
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
            LibraryRef::Bare(name) | LibraryRef::Workspace(name) => name,
            LibraryRef::Pack { name, .. } => name,
        }
    }
}

pub fn pack_item_uri(pack: &str, kind: LibraryKind, name: &str) -> String {
    cairn_uri::build_pack_item_uri(pack, kind, name)
}

pub trait LibraryItem {
    fn retain_recorded_view(&mut self, _lease: Option<RecordedLibraryLease>) {}
    fn library_id(&self) -> &str;
    fn authority(&self) -> Map<String, Value>;
}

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
    pub path: PathBuf,
    pub definitions_root: PathBuf,
    pub trust: ProjectTrust,
    pub pinned: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PackLayer {
    pub id: String,
    pub root: PathBuf,
    pub removed: BTreeSet<(LibraryKind, String)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LibraryRoots {
    pub project: Option<ProjectLayer>,
    pub workspace: PathBuf,
    pub packs: Vec<PackLayer>,
    pub unavailable_project: Option<(PathBuf, String)>,
    pub recorded_project: Option<RecordedProjectLibrary>,
}

#[derive(Debug, Clone)]
pub struct RecordedLibraryLease(std::sync::Arc<(PathBuf, std::fs::File)>);

impl RecordedLibraryLease {
    pub fn new(root: PathBuf, shared_lock: std::fs::File) -> Self {
        Self(std::sync::Arc::new((root, shared_lock)))
    }
}

impl PartialEq for RecordedLibraryLease {
    fn eq(&self, other: &Self) -> bool {
        self.0 .0 == other.0 .0
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecordedProjectLibrary {
    pub lease: Option<RecordedLibraryLease>,
    pub branch: String,
    pub commit: String,
    pub store: PathBuf,
    pub origin_authority: bool,
    pub committed_root: PathBuf,
    pub ignored_files: BTreeSet<PathBuf>,
    pub broken: Vec<BrokenDefinition>,
}

impl RecordedProjectLibrary {
    pub fn source(&self) -> String {
        let remote = if self.origin_authority { "@origin" } else { "" };
        format!("{}{remote}", self.branch)
    }

    pub fn broken_at(&self, relative: &Path) -> Option<&BrokenDefinition> {
        self.broken.iter().find(|broken| broken.defines(relative))
    }
}

impl BrokenDefinition {
    pub fn defines(&self, relative: &Path) -> bool {
        let dir = Path::new(self.kind.dir());
        relative.starts_with(dir)
            && self.name.as_deref().is_none_or(|name| {
                definition_id(dir, self.kind, relative)
                    .is_some_and(|id| id.eq_ignore_ascii_case(name))
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokenDefinition {
    pub kind: LibraryKind,
    pub name: Option<String>,
    pub path: String,
    pub error: String,
}

#[derive(Debug, Clone)]
pub struct Resolved<T> {
    pub item: T,
    pub origin: Origin,
    pub shadows: Vec<Origin>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListedStatus {
    Active,
    Untrusted,
    Collision { packs: Vec<String> },
    Blocked { reason: String },
}

impl ListedStatus {
    pub fn is_active(&self) -> bool {
        matches!(self, ListedStatus::Active)
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            ListedStatus::Active => "active",
            ListedStatus::Untrusted => "untrusted",
            ListedStatus::Collision { .. } => "collision",
            ListedStatus::Blocked { .. } => "blocked",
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
        ListedStatus::Blocked { reason } => format!("{}, refused: {reason}", origin.label()),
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

pub fn active<T>(listed: Vec<Listed<T>>) -> Vec<ConfigResult<T>> {
    listed
        .into_iter()
        .filter(|row| row.status.is_active())
        .map(|row| row.entry)
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveError {
    NotFound {
        kind: LibraryKind,
        name: String,
    },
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
    Invalid {
        path: PathBuf,
        error: String,
        origin: Option<Origin>,
    },
    Broken {
        kind: LibraryKind,
        name: String,
        origin: Origin,
        path: Box<Path>,
        package: Box<Path>,
        error: String,
    },
}

impl ResolveError {
    pub fn is_not_found(&self) -> bool {
        matches!(self, ResolveError::NotFound { .. })
    }

    fn from_entry(
        dir: &Path,
        kind: LibraryKind,
        origin: Origin,
        path: PathBuf,
        error: String,
    ) -> Self {
        let package = path
            .strip_prefix(dir)
            .ok()
            .and_then(|relative| relative.iter().next())
            .map(|entry| dir.join(entry));
        match definition_id(dir, kind, &path)
            .map(str::to_owned)
            .zip(package)
        {
            Some((name, package)) => ResolveError::Broken {
                kind,
                name,
                origin,
                path: path.into(),
                package: package.into(),
                error,
            },
            None => ResolveError::Invalid {
                path,
                error,
                origin: Some(origin),
            },
        }
    }
}

pub fn located<T>(
    resolved: Result<Resolved<T>, ResolveError>,
    path_of: impl FnOnce(T) -> PathBuf,
) -> Result<Option<(Origin, PathBuf)>, String> {
    match resolved {
        Ok(resolved) => Ok(Some((resolved.origin, path_of(resolved.item)))),
        Err(ResolveError::Broken {
            origin, package, ..
        }) => Ok(Some((origin, package.into()))),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

fn broken_definition_step(kind: LibraryKind, name: &str, origin: &Origin, path: &Path) -> String {
    let file = match origin {
        Origin::Project { .. } => crate::project_source::tree_rel(&kind.item_rel_path(name)),
        _ => path.display().to_string(),
    };
    let blocks = format!(
        "This is {}'s {kind} `{name}` ({file}), and no other definition of `{name}` is used while it is broken.",
        origin.place()
    );
    if kind == LibraryKind::Workflow {
        return format!("{blocks} Fix that file, or remove it.");
    }
    let delete = |payload: &str| {
        format!(
            "write {{target:\"cairn://{}/{name}\", mode:\"delete\"{payload}}}",
            kind.dir()
        )
    };
    match origin {
        Origin::Workspace => format!(
            "{blocks} To use the next one, delete this with {}.",
            delete(", payload:{layer:\"workspace\"}")
        ),
        Origin::Project { .. } => format!(
            "{blocks} To use the next one, delete this from a job with its own branch, with {}.",
            delete(", payload:{layer:\"project\"}")
        ),
        Origin::Pack { .. } => format!("{blocks} To remove it from the pack, {}.", delete("")),
    }
}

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

pub const TRUST_SETTINGS_PLACE: &str = "Settings → Project";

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
            ResolveError::Broken {
                kind,
                name,
                origin,
                path,
                package: _,
                error,
            } => write!(
                f,
                "{}. {}",
                error.trim_end().trim_end_matches('.'),
                broken_definition_step(*kind, name, origin, path)
            ),
        }
    }
}

impl From<ResolveError> for String {
    fn from(error: ResolveError) -> Self {
        error.to_string()
    }
}

pub fn pack_edit_refusal(kind: LibraryKind, name: &str, pack: &str) -> String {
    format!(
        "{kind} `{name}` resolves to pack {pack} ({}), and pack items are never edited; write cairn://{}/{name} with layer:\"workspace\" (or \"project\") to define one in front of it",
        pack_item_uri(pack, kind, name),
        kind.dir()
    )
}

pub fn remove_definition(
    roots: &LibraryRoots,
    kind: LibraryKind,
    name: &str,
    origin: &Origin,
    path: &Path,
) -> Result<PathBuf, String> {
    let dir = match origin {
        Origin::Pack { id } => roots.pack(id).map(|layer| layer.root.join(kind.dir())),
        _ => roots.layer_dir(kind, origin),
    };
    let canonical = dir
        .as_deref()
        .and_then(|dir| definition_id(dir, kind, path))
        .ok_or_else(|| format!("No exact {kind} definition to remove for `{name}`"))?;
    if let Some(broken) = roots
        .broken_definition(kind, canonical)
        .filter(|_| origin.is_project())
    {
        return Err(format!(
            "{}. Nothing was deleted: remove it on a branch and land that.",
            broken.error
        ));
    }
    match origin {
        Origin::Pack { id } => pack::lock::record_removal_from(
            &cairn_platform::services::RealFileSystem,
            &roots.workspace,
            id,
            kind.pack_kind(),
            canonical,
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
    pub fn workspace(config_dir: impl AsRef<Path>) -> Self {
        let config_dir = config_dir.as_ref();
        LibraryRoots {
            project: None,
            workspace: config_dir.to_path_buf(),
            packs: pack_layers(config_dir),
            unavailable_project: None,
            recorded_project: None,
        }
    }

    fn recorded_lease(&self, origin: &Origin) -> Option<RecordedLibraryLease> {
        if !origin.is_project() {
            return None;
        }
        self.recorded_project.as_ref()?.lease.clone()
    }

    pub fn with_project(mut self, project: ProjectLayer) -> Self {
        self.project = Some(project);
        self
    }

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

    pub fn layer_dir(&self, kind: LibraryKind, origin: &Origin) -> Option<PathBuf> {
        match origin {
            Origin::Project { .. } => self.project_dir(kind),
            Origin::Workspace => Some(self.workspace.join(kind.dir())),
            Origin::Pack { .. } => None,
        }
    }

    pub fn project_read_notice(&self) -> Option<String> {
        if let Some((_, error)) = &self.unavailable_project {
            return Some(error.clone());
        }
        let recorded = self.recorded_project.as_ref()?;
        Some(format!(
            "Project definitions use `{}` at `{}`. {CHECKOUT_EDITS_NOT_IN_FORCE}",
            recorded.source(),
            recorded.commit,
        ))
    }

    pub fn project_boot_notice(&self) -> Option<String> {
        if self.unavailable_project.is_some() {
            return Some(
                "This project's recorded default library could not be read, so definitions named without a layer are refused. The `cairn://agents` listing gives the reason."
                    .into(),
            );
        }
        let recorded = self.recorded_project.as_ref()?;
        self.has_project_definitions().then(|| {
            format!(
                "Project definitions use `{}` as Cairn last recorded it. {CHECKOUT_EDITS_NOT_IN_FORCE}",
                recorded.source()
            )
        })
    }

    fn has_project_definitions(&self) -> bool {
        self.recorded_project
            .as_ref()
            .is_some_and(|recorded| !recorded.broken.is_empty())
            || LibraryKind::ALL.into_iter().any(|kind| {
                self.project_dir(kind).is_some_and(|dir| {
                    sorted_entries(&dir).iter().any(|path| {
                        kind.package_file()
                            .is_some_and(|primary| path.join(primary).is_file())
                            || path.is_file()
                                && path
                                    .file_name()
                                    .and_then(|name| name.to_str())
                                    .and_then(|name| kind.file_definition_name(name))
                                    .is_some()
                    })
                })
            })
    }

    fn broken_definitions(&self, kind: LibraryKind) -> impl Iterator<Item = &BrokenDefinition> {
        self.recorded_project
            .iter()
            .filter(|_| self.project.is_some())
            .flat_map(|recorded| &recorded.broken)
            .filter(move |broken| broken.kind == kind)
    }

    pub fn broken_definition(&self, kind: LibraryKind, name: &str) -> Option<&BrokenDefinition> {
        self.broken_definitions(kind)
            .find(|broken| broken.name.as_deref().is_none_or(|broken| broken == name))
            .or_else(|| {
                self.broken_definitions(kind).find(|broken| {
                    broken
                        .name
                        .as_deref()
                        .is_some_and(|broken| broken.eq_ignore_ascii_case(name))
                })
            })
    }

    fn project_entry<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        dir: &Path,
        name: &str,
        origin: &Origin,
        load: impl Fn(&Path, &str, &Origin) -> Option<ConfigResult<T>>,
    ) -> Option<ConfigResult<T>> {
        let entry = load(dir, name, origin);
        let Some(broken) = self.broken_definition(kind, name) else {
            return entry;
        };
        let is_exact = broken.name.as_deref().is_none_or(|broken| broken == name);
        match entry {
            Some(entry) if !is_exact && entry_name(&entry, dir, kind, name) == name => Some(entry),
            _ => Some(broken_entry(dir, broken)),
        }
    }

    fn project_unavailable(&self) -> Option<ResolveError> {
        let (path, error) = self.unavailable_project.as_ref()?;
        Some(ResolveError::Invalid {
            path: path.clone(),
            error: error.clone(),
            origin: self.project_origin(),
        })
    }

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

    pub fn resolve_in<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        layer: &Origin,
        name: &str,
        load: impl Fn(&Path, &str, &Origin) -> Option<ConfigResult<T>>,
    ) -> Result<Resolved<T>, ResolveError> {
        self.in_layer(kind, layer, name, load, true)
    }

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
        if let Some(missing) = self.missing_pinned_view() {
            return Err(missing);
        }
        let not_found = || ResolveError::NotFound {
            kind,
            name: name.to_string(),
        };
        let into = |dir: &Path, origin: Origin, entry: ConfigResult<T>| match entry {
            ConfigResult::Ok(mut item) => {
                item.retain_recorded_view(self.recorded_lease(&origin));
                Ok(Resolved {
                    item,
                    origin,
                    shadows: Vec::new(),
                })
            }
            ConfigResult::Err { path, error } => {
                Err(ResolveError::from_entry(dir, kind, origin, path, error))
            }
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
                let dir = self.workspace.join(kind.dir());
                let entry = load(&dir, name, layer).ok_or_else(not_found)?;
                into(&dir, Origin::Workspace, entry)
            }
            Origin::Project { .. } => {
                if let Some(unavailable) = self.project_unavailable() {
                    return Err(unavailable);
                }
                let (Some(dir), Some(origin)) = (self.project_dir(kind), self.project_origin())
                else {
                    return Err(not_found());
                };
                let entry = self
                    .project_entry(kind, &dir, name, &origin, load)
                    .ok_or_else(not_found)?;
                if gated {
                    let canonical = entry_name(&entry, &dir, kind, name);
                    let path = entry_path(&entry, &dir, kind, &canonical);
                    self.project_gate(kind, &canonical, &path)?;
                }
                into(&dir, origin, entry)
            }
        }
    }

    pub fn resolve<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        reference: &LibraryRef,
        load: impl Fn(&Path, &str, &Origin) -> Option<ConfigResult<T>>,
    ) -> Result<Resolved<T>, ResolveError> {
        let into_item = |entry: ConfigResult<T>, dir: &Path, origin: &Origin| match entry {
            ConfigResult::Ok(mut item) => {
                item.retain_recorded_view(self.recorded_lease(origin));
                Ok(item)
            }
            ConfigResult::Err { path, error } => Err(ResolveError::from_entry(
                dir,
                kind,
                origin.clone(),
                path,
                error,
            )),
        };
        if let Some(missing) = self.missing_pinned_view() {
            return Err(missing);
        }
        let name = match reference {
            LibraryRef::Workspace(name) => {
                return self.resolve_in(kind, &Origin::Workspace, name, load)
            }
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
                let dir = layer.root.join(kind.dir());
                return match load(&dir, name, &origin) {
                    Some(entry) => {
                        let canonical = entry_name(&entry, &dir, kind, name);
                        if layer.removed.contains(&(kind, canonical.clone())) {
                            return Err(ResolveError::Removed {
                                kind,
                                pack: pack.clone(),
                                name: canonical,
                            });
                        }
                        Ok(Resolved {
                            item: into_item(entry, &dir, &origin)?,
                            origin,
                            shadows: Vec::new(),
                        })
                    }
                    None => Err(ResolveError::NotFound {
                        kind,
                        name: pack_item_uri(pack, kind, name),
                    }),
                };
            }
            LibraryRef::Bare(name) => {
                if let Some(unavailable) = self.project_unavailable() {
                    return Err(unavailable);
                }
                name
            }
        };

        let mut found: Option<(Origin, PathBuf, ConfigResult<T>)> = None;
        let mut shadows = Vec::new();
        let mut untrusted: Option<String> = None;

        if let (Some(dir), Some(origin)) = (self.project_dir(kind), self.project_origin()) {
            if let Some(entry) = self.project_entry(kind, &dir, name, &origin, &load) {
                let canonical = entry_name(&entry, &dir, kind, name);
                let path = entry_path(&entry, &dir, kind, &canonical);
                match self.project_gate(kind, &canonical, &path) {
                    Ok(()) => found = Some((origin, dir, entry)),
                    Err(ResolveError::Untrusted { path, .. }) => untrusted = Some(path),
                    Err(error) => return Err(error),
                }
            }
        }

        let workspace = Origin::Workspace;
        let dir = self.workspace.join(kind.dir());
        if let Some(entry) = load(&dir, name, &workspace) {
            if found.is_none() {
                found = Some((workspace, dir, entry));
            } else {
                shadows.push(workspace);
            }
        }

        let mut pack_hits = Vec::new();
        let mut removed = None;
        for layer in &self.packs {
            let origin = Origin::Pack {
                id: layer.id.clone(),
            };
            let dir = layer.root.join(kind.dir());
            if let Some(entry) = load(&dir, name, &origin) {
                let canonical = entry_name(&entry, &dir, kind, name);
                if layer.removed.contains(&(kind, canonical.clone())) {
                    if kind == LibraryKind::Addon {
                        removed.get_or_insert_with(|| ResolveError::Removed {
                            kind,
                            pack: layer.id.clone(),
                            name: canonical,
                        });
                    }
                    continue;
                }
                pack_hits.push((origin, dir, entry));
            }
        }
        if found.is_some() {
            shadows.extend(pack_hits.into_iter().map(|(origin, ..)| origin));
        } else if pack_hits.len() > 1 {
            return Err(ResolveError::Collision {
                kind,
                name: name.clone(),
                packs: pack_hits
                    .into_iter()
                    .filter_map(|(origin, ..)| origin.pack_id().map(str::to_string))
                    .collect(),
            });
        } else {
            found = pack_hits.pop();
        }

        match found {
            Some((origin, dir, entry)) => Ok(Resolved {
                item: into_item(entry, &dir, &origin)?,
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
                _ => Err(removed.unwrap_or_else(|| ResolveError::NotFound {
                    kind,
                    name: name.clone(),
                })),
            },
        }
    }

    pub fn list<T: LibraryItem>(
        &self,
        kind: LibraryKind,
        enumerate: impl Fn(&Path, &Origin) -> Result<Vec<(String, ConfigResult<T>)>, String>,
    ) -> Result<Vec<Listed<T>>, String> {
        if let Some(ResolveError::Invalid { path, error, .. }) = self.missing_pinned_view() {
            return Err(format!("{}: {error}", path.display()));
        }
        let mut groups =
            BTreeMap::<String, BTreeMap<Origin, BTreeMap<String, ConfigResult<T>>>>::new();
        let mut rows = Vec::new();
        let mut add_layer = |dir: &Path,
                             origin: Origin,
                             removed: Option<&BTreeSet<(LibraryKind, String)>>|
         -> Result<(), String> {
            let mut entries = Vec::new();
            if origin.is_project() {
                entries.extend(self.broken_definitions(kind).map(|broken| {
                    let name = broken.name.as_deref().unwrap_or(kind.dir());
                    (name.to_owned(), broken_entry(dir, broken))
                }));
            }
            if dir.is_dir() {
                let broken: BTreeSet<_> = entries.iter().map(|(name, _)| name.clone()).collect();
                entries.extend(
                    enumerate(dir, &origin)?
                        .into_iter()
                        .filter(|(name, _)| !broken.contains(name)),
                );
            }
            for (name, mut entry) in entries {
                if let ConfigResult::Ok(item) = &mut entry {
                    item.retain_recorded_view(self.recorded_lease(&origin));
                }
                if removed.is_some_and(|removed| removed.contains(&(kind, name.clone()))) {
                    continue;
                }
                if origin.is_project()
                    && !self.project.as_ref().is_some_and(|p| p.trust.is_trusted())
                {
                    rows.push(Listed {
                        name,
                        entry,
                        origin: origin.clone(),
                        shadows: Vec::new(),
                        status: ListedStatus::Untrusted,
                    });
                } else {
                    groups
                        .entry(name.to_ascii_lowercase())
                        .or_default()
                        .entry(origin.clone())
                        .or_default()
                        .entry(name)
                        .or_insert(entry);
                }
            }
            Ok(())
        };
        if self.unavailable_project.is_none() {
            if let (Some(origin), Some(dir)) = (self.project_origin(), self.project_dir(kind)) {
                add_layer(&dir, origin, None)?;
            }
        }
        add_layer(&self.workspace.join(kind.dir()), Origin::Workspace, None)?;
        for layer in &self.packs {
            add_layer(
                &layer.root.join(kind.dir()),
                Origin::Pack {
                    id: layer.id.clone(),
                },
                Some(&layer.removed),
            )?;
        }

        let blocked = self
            .project
            .as_ref()
            .filter(|project| project.trust.is_trusted())
            .and_then(|_| {
                self.broken_definitions(kind)
                    .find(|broken| broken.name.is_none())
            });
        for layers in groups.into_values() {
            let mut layers = layers.into_iter();
            let Some((origin, entries)) = layers.next() else {
                continue;
            };
            let shadows: Vec<_> = layers.map(|(origin, _)| origin).collect();
            let mut collisions: Vec<_> = shadows
                .iter()
                .filter_map(|origin| origin.pack_id().map(str::to_owned))
                .collect();
            let status = if let Some(blocked) = blocked.filter(|_| !origin.is_project()) {
                ListedStatus::Blocked {
                    reason: blocked.error.clone(),
                }
            } else if let Some(pack) = origin.pack_id().filter(|_| !collisions.is_empty()) {
                collisions.insert(0, pack.to_owned());
                ListedStatus::Collision { packs: collisions }
            } else {
                ListedStatus::Active
            };
            for (name, entry) in entries {
                rows.push(Listed {
                    name,
                    entry,
                    origin: origin.clone(),
                    shadows: if status == ListedStatus::Active {
                        shadows.clone()
                    } else {
                        Vec::new()
                    },
                    status: status.clone(),
                });
            }
        }
        rows.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(rows)
    }
}

const CHECKOUT_EDITS_NOT_IN_FORCE: &str = "Checkout edits to tracked definitions and nonignored untracked definitions are not in force. Ignored local definitions can be used separately; ignored files inside committed packages are not used.";

fn broken_entry<T>(dir: &Path, broken: &BrokenDefinition) -> ConfigResult<T> {
    ConfigResult::Err {
        path: dir.parent().unwrap_or(dir).join(&broken.path),
        error: broken.error.clone(),
    }
}

fn entry_path<T>(entry: &ConfigResult<T>, dir: &Path, kind: LibraryKind, name: &str) -> PathBuf {
    match entry {
        ConfigResult::Err { path, .. } => path.clone(),
        ConfigResult::Ok(_) => dir.parent().unwrap_or(dir).join(kind.item_rel_path(name)),
    }
}

pub fn matching_definition(
    dir: &Path,
    id: &str,
    classify: impl Fn(&Path) -> Option<(&str, u8)>,
) -> Result<Option<PathBuf>, String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Ok(None);
    };
    matching_definition_paths(
        dir,
        id,
        entries.flatten().map(|entry| entry.path()),
        classify,
    )
}

pub fn matching_definition_paths(
    dir: &Path,
    id: &str,
    paths: impl IntoIterator<Item = PathBuf>,
    classify: impl Fn(&Path) -> Option<(&str, u8)>,
) -> Result<Option<PathBuf>, String> {
    let candidates = paths
        .into_iter()
        .filter_map(|path| {
            let (stem, rank) = classify(&path)?;
            if !stem.eq_ignore_ascii_case(id) {
                return None;
            }
            Some((stem != id, rank, stem.to_owned(), path))
        })
        .collect();
    select_definition(dir, id, candidates)
}

fn select_definition(
    dir: &Path,
    id: &str,
    mut candidates: Vec<(bool, u8, String, PathBuf)>,
) -> Result<Option<PathBuf>, String> {
    candidates.sort();
    let Some((inexact, _, stem, path)) = candidates.first() else {
        return Ok(None);
    };
    if *inexact {
        if let Some((_, _, other, _)) = candidates.iter().find(|c| &c.2 != stem) {
            return Err(format!(
                "definition id `{id}` matches both `{stem}` and `{other}` in {}; name one exactly",
                dir.display()
            ));
        }
    }
    Ok(Some(path.clone()))
}

pub fn load_matching<T>(
    dir: &Path,
    id: &str,
    classify: impl Fn(&Path) -> Option<(&str, u8)>,
    load: impl FnOnce(PathBuf) -> ConfigResult<T>,
) -> Option<ConfigResult<T>> {
    match matching_definition(dir, id, classify) {
        Ok(path) => path.map(load),
        Err(error) => Some(ConfigResult::Err {
            path: dir.to_path_buf(),
            error,
        }),
    }
}

pub fn file_definition<'a>(path: &'a Path, extension: &str) -> Option<(&'a str, u8)> {
    if path.extension()?.to_str()? != extension || !path.is_file() {
        return None;
    }
    Some((path.file_stem()?.to_str()?, 0))
}

fn definition_id<'a>(dir: &Path, kind: LibraryKind, path: &'a Path) -> Option<&'a str> {
    let relative = path.strip_prefix(dir).ok()?;
    let first = Path::new(relative.iter().next()?);
    match kind {
        LibraryKind::Workflow => first.to_str(),
        LibraryKind::Skill
            if !first.extension().is_some_and(|ext| ext == "md")
                || relative.components().count() > 1
                || path.is_dir() =>
        {
            first.to_str()
        }
        _ => first.file_stem()?.to_str(),
    }
}

fn entry_name<T: LibraryItem>(
    entry: &ConfigResult<T>,
    dir: &Path,
    kind: LibraryKind,
    requested: &str,
) -> String {
    match entry {
        ConfigResult::Ok(item) => item.library_id(),
        ConfigResult::Err { path, .. } => definition_id(dir, kind, path).unwrap_or(requested),
    }
    .to_owned()
}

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

pub mod trust {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{OnceLock, RwLock};

    #[derive(Debug, Clone)]
    struct Entry {
        key: String,
        trust: ProjectTrust,
        source: Option<String>,
    }

    #[derive(Default)]
    struct Registry {
        entries: BTreeMap<PathBuf, Entry>,
        newest_landed: BTreeMap<String, RefreshTurn>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub struct RefreshTurn(u64);

    impl RefreshTurn {
        // WHY: a refresh takes its turn before its first read, so a later turn has read every
        // change an earlier one could have.
        pub fn take() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            Self(NEXT.fetch_add(1, Ordering::SeqCst))
        }
    }

    fn registry() -> &'static RwLock<Registry> {
        static REGISTRY: OnceLock<RwLock<Registry>> = OnceLock::new();
        REGISTRY.get_or_init(Default::default)
    }

    pub fn set(path: &Path, key: &str, trust: ProjectTrust) {
        let mut registry = registry().write().unwrap_or_else(|e| e.into_inner());
        registry.entries.insert(
            path.to_path_buf(),
            Entry {
                key: key.to_string(),
                trust,
                source: None,
            },
        );
    }

    pub fn replace_all(
        source: &str,
        turn: RefreshTurn,
        entries: impl IntoIterator<Item = (PathBuf, String, ProjectTrust)>,
    ) {
        let mut registry = registry().write().unwrap_or_else(|e| e.into_inner());
        if registry
            .newest_landed
            .get(source)
            .is_some_and(|newest| *newest > turn)
        {
            return;
        }
        registry.newest_landed.insert(source.to_string(), turn);
        registry
            .entries
            .retain(|_, entry| entry.source.as_deref() != Some(source));
        for (path, key, trust) in entries {
            registry.entries.insert(
                path,
                Entry {
                    key,
                    trust,
                    source: Some(source.to_string()),
                },
            );
        }
    }

    pub fn remove(path: &Path) {
        registry()
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .remove(path);
    }

    pub fn is_trusted(path: &Path) -> bool {
        project_layer(path).trust.is_trusted()
    }

    pub fn project_layer(path: &Path) -> ProjectLayer {
        let registry = registry().read().unwrap_or_else(|e| e.into_inner());
        let map = &registry.entries;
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

#[cfg(any(test, feature = "test-utils"))]
pub mod test_support {
    use super::*;

    pub fn trusted_roots(config_dir: &Path, project_dir: &Path) -> LibraryRoots {
        LibraryRoots::workspace(config_dir).with_project(project(
            project_dir,
            "demo",
            ProjectTrust::Trusted,
        ))
    }

    pub fn project_root(project: &Path) -> PathBuf {
        crate::project_source::library_dir(project)
    }

    pub fn pack_root(workspace: &Path, pack_id: &str) -> PathBuf {
        pack::lock::pack_dir(workspace, pack_id)
    }

    pub fn write_item(layer_root: &Path, kind: LibraryKind, name: &str, body: &str) -> PathBuf {
        let path = layer_root.join(kind.item_rel_path(name));
        std::fs::create_dir_all(path.parent().expect("item paths have a parent")).unwrap();
        std::fs::write(&path, body).unwrap();
        path
    }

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

    pub fn write_pack_item(
        workspace: &Path,
        pack_id: &str,
        kind: LibraryKind,
        name: &str,
        body: &str,
    ) -> PathBuf {
        let mut lock = pack::lock::read_lock(workspace, pack_id).expect("the pack is installed");
        lock.items
            .push(pack::PackItem::file(kind.pack_kind(), name, kind.item_rel_path(name)).into());
        pack::lock::write_lock(&cairn_platform::services::RealFileSystem, workspace, &lock)
            .unwrap();
        write_item(&pack_root(workspace, pack_id), kind, name, body)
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

#[cfg(test)]
mod name_matching_tests {
    use super::*;

    #[test]
    fn exact_names_win_but_inexact_variants_are_ambiguous() {
        let dir = Path::new("agents");
        let entries = ["Explore", "explore"];
        let lookup = |id: &str| {
            select_definition(
                dir,
                id,
                entries
                    .iter()
                    .map(|&stem| {
                        (
                            stem != id,
                            0,
                            stem.to_owned(),
                            dir.join(format!("{stem}.md")),
                        )
                    })
                    .collect(),
            )
        };
        assert_eq!(lookup("Explore").unwrap(), Some(dir.join("Explore.md")));
        assert!(lookup("EXPLORE").unwrap_err().contains("name one exactly"));
    }
}
