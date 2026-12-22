//! Where one executor keeps each kind of state.
//!
//! An executor's state splits by what losing it would cost. The **home** holds
//! what the machine needs in order to exist as an executor and cannot
//! regenerate: the generation lock, the owner record, the survivor and
//! cell-epoch ledgers, storage state, and the authorities of work that runs
//! outside any cell (existing checkouts and scratch-only residencies). The
//! **build root** holds derived, rebuildable state that grows without bound: the
//! per-project cell inventories, the managed object cache, and the dependency
//! catalog. Cells share blocks with the object cache by copy-on-write, which
//! only works within one volume, so these move together or not at all. **Cache
//! home** is the directory the external build caches (CI targets, the asset
//! cache, sccache, the shared dev target) are found under, by fixed leaf names.
//!
//! With nothing configured the build root is the home and cache home is the
//! home's parent, which is the user's home directory for every standard layout:
//! today's paths, byte for byte. The accessors here are the only place that
//! layout is spelled, so moving the build root is a change of one value.

use std::path::{Path, PathBuf};

use crate::runtime::BUILD_SLOTS_DIR;

pub const CONTAINED_CHECKOUT_ROOT: &str = "/work/managed-checkouts";

/// The directory, inside an inventory or a project's cell root, that holds cell
/// authorities.
pub const AUTHORITY_DIR: &str = ".authority";
/// The managed object cache's directory under the build root.
pub const MANAGED_OBJECTS_DIR: &str = "managed-objects";
/// The managed object cache's pack scratch under the build root.
pub const PACK_SCRATCH_DIR: &str = "pack-scratch";
/// The dependency catalog's directory under the build root.
pub const DEPENDENCY_CATALOG_DIR: &str = "dependency-catalog";
/// The object-plane mirror's store and pack spool under the build root: a
/// disposable copy of the runner's Git objects, present only while the runner
/// assigns this executor as a mirror.
pub const OBJECT_MIRROR_DIR: &str = "object-mirror";
/// The object-plane directory in the home: the executor's proof key, which
/// binds the grants it is routed with to this machine.
pub const OBJECT_PLANE_DIR: &str = "object-plane";
/// The tool cache's directory under the build root.
pub const TOOL_CACHE_DIR: &str = "tool-cache";
/// The inference directory under the build root: everything the inference
/// deployments this executor heads write on it. One directory per deployment
/// for the scripts the executor runs and what they said (`cairn-exec`'s
/// `deployment`), and the rendered scripts' own [`INFERENCE_RUN_DIR`],
/// [`INFERENCE_ARTIFACTS_DIR`] and [`INFERENCE_SOURCES_DIR`] (`cairn-inference`'s
/// `render`). Model weights are not here: they live in the account's Hugging
/// Face cache.
pub const INFERENCE_DIR: &str = "inference";
/// The variable every deployment script is run with, naming
/// [`ExecutorPaths::inference_dir`]. The scripts are rendered orch-side, so
/// this is the only way they learn where the executor keeps its state;
/// `cairn-inference` spells the same name.
pub const INFERENCE_DIR_ENV: &str = "CAIRN_INFERENCE_DIR";
/// Native servers' pid files, logs and per-server state, by server name.
pub const INFERENCE_RUN_DIR: &str = "run";
pub const INFERENCE_ADAPTERS_DIR: &str = "adapters";
/// Native runtimes made runnable, one directory per artifact hash.
pub const INFERENCE_ARTIFACTS_DIR: &str = "artifacts";
/// Pinned source checkouts container ranks mount, one per commit.
pub const INFERENCE_SOURCES_DIR: &str = "sources";

/// Where scripts rendered before [`INFERENCE_DIR_ENV`] kept their state, and
/// where a peer reached over ssh (which the head's environment never reaches)
/// still does: `~/.cairn/inference` under the user's home directory, whatever
/// the executor's own home is.
pub fn user_inference_dir(user_home: &Path) -> PathBuf {
    user_home.join(".cairn").join(INFERENCE_DIR)
}

/// The environment variable naming the tool cache to the processes an executor
/// runs. The confined cell's policy grants exactly the directory it names (see
/// `cairn_sandbox::default_writable_extra`).
pub const TOOL_CACHE_ENV: &str = "CAIRN_TOOL_CACHE";
/// The directory, beside `build-slots/`, that holds every `$TMPDIR` an
/// executor exports, one level down under a fixed-length name (see
/// [`scratch_tree_name`]):
///
/// - a cell's scratch is `tmp/c<hex>` itself (see [`cell_scratch_dir`]);
/// - a node scratch replica is `tmp/n<hex>/`, holding `tree/` (the `$TMPDIR`),
///   `cache.git/`, the replica's own `index`, and `state.json`.
///
/// The name is short, and the scratch's depth fixed, because a pathname unix
/// socket bound under `$TMPDIR` has to fit `sockaddr_un.sun_path`: 108 bytes on
/// Linux and 104 on macOS, the terminating NUL included. The scratch is the one
/// place a fenced job may bind a socket its later spawns can still reach (see
/// `cairn_sandbox::SandboxPolicy::allow_job_sockets_in`), so every byte of its
/// path is a byte the job's socket names cannot use. Nested under a cell's
/// authority or named by a full scratch id it left about 30.
///
/// A tool that canonicalizes its socket directory (tmux does) sees this real
/// path, which is why the scratch lives here rather than behind a short alias.
pub const SCRATCH_TREES_DIR: &str = "tmp";
/// The directory inside a node scratch replica that is the `$TMPDIR` itself.
pub const NODE_SCRATCH_TREE_DIR: &str = "tree";
/// The directory inside a node scratch replica that is the node's own
/// general-purpose cache, its `$XDG_CACHE_HOME` on this machine. A sibling of
/// [`NODE_SCRATCH_TREE_DIR`], never inside it: the cache does not travel with
/// the scratch, and it goes with the replica when the node closes.
pub const NODE_CACHE_DIR: &str = "xdg-cache";
/// The variable that names a spawn's general-purpose cache.
pub const XDG_CACHE_HOME_ENV: &str = "XDG_CACHE_HOME";
/// The variable clang reads for where it caches implicitly built modules.
pub const CLANG_MODULE_CACHE_ENV: &str = "CLANG_MODULE_CACHE_PATH";

/// The cache variables a spawn whose general-purpose cache is `cache` is
/// given: `XDG_CACHE_HOME`, and clang's module cache beneath it.
///
/// Apple's clang caches modules (`@import`, `-fmodules`) in the account's
/// `DARWIN_USER_CACHE_DIR` under `/var/folders`, which `XDG_CACHE_HOME` does
/// not move and no fence grants; elsewhere clang already derives the same
/// place from `XDG_CACHE_HOME`, so naming it is one rule on every platform.
pub fn spawn_cache_env(cache: &Path) -> [(&'static str, PathBuf); 2] {
    [
        (XDG_CACHE_HOME_ENV, cache.to_path_buf()),
        (
            CLANG_MODULE_CACHE_ENV,
            cache.join("clang").join("ModuleCache"),
        ),
    ]
}

/// The node cache beside `tree` when `tree` is a node scratch replica's
/// [`NODE_SCRATCH_TREE_DIR`] (`tmp/n<hex>/tree`), else `None`.
pub fn node_cache_dir(tree: &Path) -> Option<PathBuf> {
    let replica = tree.parent()?;
    let is_replica = tree.file_name()? == NODE_SCRATCH_TREE_DIR
        && replica
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| is_scratch_tree_name(ScratchTreeKind::Node, name));
    is_replica.then(|| replica.join(NODE_CACHE_DIR))
}

/// The general-purpose cache (`$XDG_CACHE_HOME`) of a long-lived spawn whose
/// `$TMPDIR` is `temp_dir`: its node's cache when `temp_dir` is a node
/// replica's tree, otherwise a directory inside `temp_dir` itself, which goes
/// with that scratch when it is reset. A batch without a node scratch is
/// given an attempt-owned cache instead, removed when the attempt ends.
pub fn spawn_cache_dir(temp_dir: &Path) -> PathBuf {
    node_cache_dir(temp_dir).unwrap_or_else(|| temp_dir.join(NODE_CACHE_DIR))
}
/// Hex digits of the identity digest in a scratch tree's name.
pub const SCRATCH_TREE_DIGEST_HEX: usize = 11;
/// A scratch tree's name: its kind letter and the digest.
pub const SCRATCH_TREE_NAME_LEN: usize = 1 + SCRATCH_TREE_DIGEST_HEX;

/// What a directory under [`SCRATCH_TREES_DIR`] is. Each kind has its own
/// letter, so one never mistakes the other for its own: a cell's scratch is
/// tenant space, and a tenant may write a `state.json` into it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScratchTreeKind {
    /// A cell's scratch, named by its authority's place under the root.
    Cell,
    /// A node scratch replica, named by its scratch id.
    Node,
}

impl ScratchTreeKind {
    fn letter(self) -> char {
        match self {
            Self::Cell => 'c',
            Self::Node => 'n',
        }
    }
}

/// The name a scratch tree of `kind` whose identity is `identity` has under
/// [`SCRATCH_TREES_DIR`]: the kind letter, then the leading hex digits of a
/// SHA-256 over the kind and the identity. Fixed length whatever the identity,
/// so no project key, cell id, or scratch id can lengthen a `$TMPDIR`.
pub fn scratch_tree_name(kind: ScratchTreeKind, identity: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update([kind.letter() as u8, 0]);
    digest.update(identity);
    let mut name = String::with_capacity(SCRATCH_TREE_NAME_LEN);
    name.push(kind.letter());
    name.push_str(&hex::encode(digest.finalize())[..SCRATCH_TREE_DIGEST_HEX]);
    name
}

/// Whether `name` has the shape [`scratch_tree_name`] gives `kind`. A staged
/// discard beside a tree (`<name>.discard-*`) does not.
pub fn is_scratch_tree_name(kind: ScratchTreeKind, name: &str) -> bool {
    name.len() == SCRATCH_TREE_NAME_LEN
        && name.starts_with(kind.letter())
        && name[1..]
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// The replica directory for a full node scratch ID, below the executor's
/// scratch trees directory.
pub fn node_scratch_replica_name(scratch_id: &str) -> String {
    scratch_tree_name(ScratchTreeKind::Node, scratch_id.as_bytes())
}

/// Interpret an absolute executor path as an address in the caller's scratch.
/// Pass the full scratch ID from authenticated ownership, not from the path.
/// The prefix locates no filesystem: even a fabricated prefix or a name
/// collision can only address this scratch, not a host path or another ID.
///
/// The first replica/tree pair takes precedence, including when it names a
/// different scratch. A recognized own address with invalid syntax returns an
/// error; callers must not fall back to writing it as a host path.
pub fn parse_node_scratch_target(
    path: &str,
    scratch_id: &str,
) -> Result<Option<String>, &'static str> {
    let windows_separator = |c| matches!(c, '\\' | '/');
    let bytes = path.as_bytes();
    let drive_absolute = bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && windows_separator(char::from(bytes[2]));
    let unc = path.starts_with(r"\\");
    let windows = drive_absolute || unc;
    let tail = if drive_absolute {
        &path[3..]
    } else if unc {
        &path[2..]
    } else if let Some(tail) = path.strip_prefix('/') {
        tail
    } else {
        return Ok(None);
    };
    let parts: Vec<_> = tail.split(|c| c == '/' || (windows && c == '\\')).collect();
    // A UNC server and share are the root, not candidate replica components.
    let Some(components) = parts.get(if unc { 2.. } else { 0.. }) else {
        return Ok(None);
    };
    let Some(index) = components.windows(2).position(|pair| {
        is_scratch_tree_name(ScratchTreeKind::Node, pair[0]) && pair[1] == NODE_SCRATCH_TREE_DIR
    }) else {
        return Ok(None);
    };
    if components[index] != node_scratch_replica_name(scratch_id) {
        return Ok(None);
    }
    let (prefix, suffix) = parts.split_at(parts.len() - components.len() + index + 2);
    if prefix.iter().any(|part| {
        matches!(*part, "" | "." | "..")
            || part.contains('\0')
            || (windows && !is_portable_scratch_component(part))
    }) {
        return Err("invalid absolute node scratch address");
    }
    let relative = suffix.join("/");
    if !is_portable_node_scratch_path(&relative) {
        return Err("invalid node scratch file path");
    }
    Ok(Some(relative))
}

/// Whether a slash-separated relative path can safely name a node scratch file.
/// Scratch travels between platforms: this rejects Windows devices, streams
/// and trailing aliases, as well as Git metadata and traversal.
pub fn is_portable_node_scratch_path(path: &str) -> bool {
    path.split('/').all(|part| {
        is_portable_scratch_component(part)
            && !part.eq_ignore_ascii_case(".git")
            && !part.eq_ignore_ascii_case("git~1")
    })
}

const ATTACHMENT_SCRATCH_DIR: &str = "attachments";
const ATTACHMENT_NAME_MAX_CHARS: usize = 120;

/// Where a materialized attachment lands in a node scratch:
/// `attachments/{ordinal}-{name}`, a path [`is_portable_node_scratch_path`]
/// accepts whatever `file_name` says.
///
/// The name keeps its extension, which is often the only thing telling a tool
/// what it has been handed. Traversal is foreclosed by taking the basename
/// across both separators and mapping every character outside
/// `[A-Za-z0-9._-]` away; the ordinal prefix keeps same-named attachments
/// apart and rules out reserved device names.
pub fn attachment_scratch_path(ordinal: i32, file_name: &str) -> String {
    let basename = file_name.rsplit(['/', '\\']).next().unwrap_or_default();
    let sanitized: String = basename
        .chars()
        .take(ATTACHMENT_NAME_MAX_CHARS)
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = sanitized.trim_end_matches('.');
    let name = if trimmed.is_empty() {
        "attachment"
    } else {
        trimmed
    };
    format!("{ATTACHMENT_SCRATCH_DIR}/{ordinal}-{name}")
}

fn is_portable_scratch_component(part: &str) -> bool {
    if part.is_empty()
        || part.ends_with(['.', ' '])
        || part.chars().any(|c| {
            c.is_ascii_control() || matches!(c, '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|')
        })
    {
        return false;
    }
    let stem = part
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(' ');
    let upper = stem.to_ascii_uppercase();
    !matches!(
        upper.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !upper
        .strip_prefix("COM")
        .or_else(|| upper.strip_prefix("LPT"))
        .is_some_and(|suffix| {
            matches!(
                suffix,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

/// A cell's scratch, from where its authority lives: `<root>/tmp/c<hex>`,
/// where `<root>` holds the `build-slots` directory the authority is under (the
/// build root for a project's cells, the home for the machine authority's), and
/// the digest is of the authority's path relative to `<root>`.
///
/// Derived, never recorded: the same authority always names the same scratch,
/// on the same volume as its authority, and a build root that moves whole
/// keeps every name. `None` for an authority under no `build-slots` directory.
pub fn cell_scratch_dir(authority: &Path) -> Option<PathBuf> {
    let inventory = authority
        .ancestors()
        .skip(1)
        .find(|ancestor| ancestor.file_name() == Some(std::ffi::OsStr::new(BUILD_SLOTS_DIR)))?;
    let root = inventory.parent()?;
    let relative = authority.strip_prefix(root).ok()?;
    Some(root.join(SCRATCH_TREES_DIR).join(scratch_tree_name(
        ScratchTreeKind::Cell,
        relative.as_os_str().as_encoded_bytes(),
    )))
}

/// The prefix of a per-call directory's name inside a cell's scratch.
pub const PER_CALL_DIR_PREFIX: &str = "pc-";
/// Hex digits of the digest in a per-call directory's name.
pub const PER_CALL_DIR_DIGEST_HEX: usize = 12;

/// The directory a per-call batch (a page call's) runs in beneath its cell's
/// scratch, `pc-<hex>`: its items' cwd, `HOME` and `TMPDIR`.
///
/// Derived from the request and attempt the batch was placed under, never
/// recorded, so everything that holds the batch's ownership names the same
/// directory: the release that removes it once its tree is proven gone, the
/// drain that waits on a survivor in it, the sweep that discards one nothing
/// names, and the executor page that reports it. Fixed length for the reason a
/// scratch tree's name is (see [`SCRATCH_TREES_DIR`]): a socket bound in it
/// has to fit `sun_path`.
pub fn per_call_dir_name(request_id: &str, attempt_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(request_id.as_bytes());
    digest.update([0]);
    digest.update(attempt_id.as_bytes());
    format!(
        "{PER_CALL_DIR_PREFIX}{}",
        &hex::encode(digest.finalize())[..PER_CALL_DIR_DIGEST_HEX]
    )
}

/// Whether `name` has the shape [`per_call_dir_name`] gives. A staged discard
/// beside one (`<name>.discard-*`) does not.
pub fn is_per_call_dir_name(name: &str) -> bool {
    name.strip_prefix(PER_CALL_DIR_PREFIX)
        .is_some_and(|digest| {
            digest.len() == PER_CALL_DIR_DIGEST_HEX
                && digest
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        })
}
/// Cache home's directory under a configured build root.
pub const CACHE_HOME_DIR: &str = "cache-home";
/// The directory beneath cache home that holds the shared build caches a
/// fenced spawn may write ([`SHARED_CACHE_LEAVES`]). Only those leaves are
/// granted, never this directory whole: in the home layout it is the user's
/// `~/.cache`, and anything else written there would be owned by nobody.
pub const CACHE_HOME_WRITABLE_DIR: &str = ".cache";
/// The shared caches under cache home's [`CACHE_HOME_WRITABLE_DIR`] that every
/// fenced spawn may write, each granted exactly: sccache's local store (the
/// `SCCACHE_DIR` `scripts/cache-wrapper.sh` derives) and the immutable asset
/// cache. They outlive every node, so their bytes are accounted as shared
/// caches and never reclaimed at a node's end.
pub const SHARED_CACHE_LEAVES: [&str; 2] = ["sccache", ASSET_CACHE_LEAF];
/// The content-addressed cache of pinned release assets, keyed
/// `<sha256>-<asset>` (`scripts/lib/pinned-download.ts`, and the build scripts
/// `src-tauri/build-assets.json` registers).
pub const ASSET_CACHE_LEAF: &str = "cairn-assets";

/// Each of [`SHARED_CACHE_LEAVES`] under `cache_home`.
pub fn shared_cache_dirs(cache_home: &Path) -> Vec<PathBuf> {
    SHARED_CACHE_LEAVES
        .iter()
        .map(|leaf| cache_home.join(CACHE_HOME_WRITABLE_DIR).join(leaf))
        .collect()
}
/// The environment variable naming cache home to processes Cairn launches.
/// Unset means the user's home directory.
pub const CACHE_HOME_ENV: &str = "CAIRN_CACHE_HOME";
/// The file at a configured build root that identifies it as that build root.
/// A directory without it, or with another id in it, is not the build root:
/// an empty mount point, a different drive mounted at the same path, and a
/// path that does not exist all read the same way, as an absent volume.
pub const BUILD_ROOT_MARKER: &str = ".cairn-build-root";
/// The environment variables a runner starts its colocated executor with to
/// configure a build root apart from the home: its path, and the id its marker
/// must carry.
pub const BUILD_ROOT_ENV: &str = "CAIRN_EXECUTOR_BUILD_ROOT";
pub const BUILD_ROOT_ID_ENV: &str = "CAIRN_EXECUTOR_BUILD_ROOT_ID";

/// A build root configured apart from an executor's home: where it is, and the
/// id its marker must carry for the executor to treat it as present.
///
/// One declaration for every side that handles it: the runner's settings hold
/// it, the runner's supervisor hands it to the colocated executor through
/// [`BUILD_ROOT_ENV`] and [`BUILD_ROOT_ID_ENV`], and the executor probes it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BuildRootDeclaration {
    pub path: PathBuf,
    pub id: String,
}

impl BuildRootDeclaration {
    /// The declaration a parent runner set in this process's environment, if
    /// it set one. Both variables or neither: one alone is ignored.
    pub fn from_env() -> Option<Self> {
        let path = std::env::var_os(BUILD_ROOT_ENV)?;
        let id = std::env::var(BUILD_ROOT_ID_ENV).ok()?;
        (!path.is_empty() && !id.trim().is_empty()).then(|| Self {
            path: PathBuf::from(path),
            id: id.trim().to_string(),
        })
    }

    /// The variables that hand this declaration to a child executor.
    pub fn launch_env(&self) -> [(&'static str, std::ffi::OsString); 2] {
        [
            (BUILD_ROOT_ENV, self.path.clone().into_os_string()),
            (BUILD_ROOT_ID_ENV, self.id.clone().into()),
        ]
    }

    /// Cache home under this build root.
    pub fn cache_home(&self) -> PathBuf {
        self.path.join(CACHE_HOME_DIR)
    }
}

/// The id in `root`'s build-root marker, trimmed.
pub fn read_build_root_marker(root: &Path) -> std::io::Result<String> {
    std::fs::read_to_string(root.join(BUILD_ROOT_MARKER)).map(|id| id.trim().to_string())
}

/// A directory the executor names to every process it runs, through `env`.
///
/// Every consumer of one of these requires it to exist. Cache home's
/// consumers go further: one that is missing reads as an unmounted build
/// volume and they refuse, so a name exported without its directory fails
/// every build with a message naming the wrong cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedDir {
    pub env: &'static str,
    pub path: PathBuf,
    /// The deepest directory to create for it: `path` itself, or the part of
    /// it a fence grants. A grant must exist when the policy is built (Linux
    /// landlock ignores a path it cannot open), and a fenced spawn could not
    /// create it under a parent it may not write.
    pub create: PathBuf,
}

/// Create `dir` if it is missing, and say why when it is not created.
///
/// A directory under the declared `build_root` is created only while that root
/// carries its marker with the declared id, which is the same evidence the
/// executor admits work on: the volume is mounted and is this build root. An
/// unmounted mount point, or another drive mounted in its place, gains
/// nothing. A directory outside any declared build root (the home layout) is
/// created as it is.
///
/// A directory that already exists costs one `stat`, and the marker is read
/// only when there is something to create.
pub fn ensure_exported_dir(
    dir: &Path,
    build_root: Option<&BuildRootDeclaration>,
) -> Result<(), String> {
    if dir.is_dir() {
        return Ok(());
    }
    if let Some(root) = build_root.filter(|root| dir.starts_with(&root.path)) {
        match read_build_root_marker(&root.path) {
            Ok(id) if id == root.id => {}
            Ok(_) => {
                return Err(format!(
                    "not created: the build root {}'s {BUILD_ROOT_MARKER} names another build root",
                    root.path.display()
                ))
            }
            Err(error) => {
                return Err(format!(
                    "not created: the build root {} has no readable {BUILD_ROOT_MARKER} ({}), so its volume is not mounted",
                    root.path.display(),
                    error.kind()
                ))
            }
        }
    }
    std::fs::create_dir_all(dir).map_err(|error| format!("create {}: {error}", dir.display()))
}

/// Write `id` into `root`'s build-root marker. `root` must already exist: the
/// marker is written into a mounted volume, never in place of one.
pub fn write_build_root_marker(root: &Path, id: &str) -> std::io::Result<()> {
    if !root.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("build root {} is not a directory", root.display()),
        ));
    }
    std::fs::write(root.join(BUILD_ROOT_MARKER), format!("{id}\n"))
}

/// The directory holding an executor's machine-wide authority files: the
/// generation lock, the owner record, the ledgers, and the authorities of work
/// outside any cell. Always under the home, whatever the build root, so the
/// handoff between executor generations never depends on a removable volume.
pub fn machine_authority_dir(home: &Path) -> PathBuf {
    home.join(BUILD_SLOTS_DIR).join(AUTHORITY_DIR)
}

/// The record of which build root an executor last ran on and which former
/// roots still owe retirement (`cairn-exec`'s `build_root_retirement`).
/// Machine authority, so it stays under the home whatever the build root: it
/// is the only pointer to a root the executor no longer uses.
pub const BUILD_ROOT_LIFECYCLE_FILE: &str = "build-root-lifecycle.json";

/// See [`BUILD_ROOT_LIFECYCLE_FILE`].
pub fn build_root_lifecycle_path(home: &Path) -> PathBuf {
    machine_authority_dir(home).join(BUILD_ROOT_LIFECYCLE_FILE)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutorPaths {
    home: PathBuf,
    build_root: PathBuf,
    cache_home: Option<PathBuf>,
}

impl ExecutorPaths {
    /// The default layout: everything derived under `home`, external caches
    /// under its parent.
    pub fn new(home: impl Into<PathBuf>) -> Self {
        let home = home.into();
        Self {
            cache_home: home.parent().map(Path::to_path_buf),
            build_root: home.clone(),
            home,
        }
    }

    /// Keep derived state under `build_root` instead of the home. The external
    /// caches follow it, to [`CACHE_HOME_DIR`] beneath it, so nothing that grows
    /// with builds stays on the home's volume.
    pub fn with_build_root(mut self, build_root: impl Into<PathBuf>) -> Self {
        self.build_root = build_root.into();
        self.cache_home = Some(self.build_root.join(CACHE_HOME_DIR));
        self
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    pub fn build_root(&self) -> &Path {
        &self.build_root
    }

    /// Whether derived state lives somewhere other than the home, and so on a
    /// volume that may come and go.
    pub fn has_separate_build_root(&self) -> bool {
        self.build_root != self.home
    }

    /// See [`machine_authority_dir`].
    pub fn machine_authority_dir(&self) -> PathBuf {
        machine_authority_dir(&self.home)
    }

    /// The directory holding every project's cell root.
    pub fn cell_inventory(&self) -> PathBuf {
        self.build_root.join(BUILD_SLOTS_DIR)
    }

    /// One project's cell root. `component` must already be a single safe path
    /// component; the executor derives it from the project key.
    pub fn project_cell_root(&self, component: &str) -> PathBuf {
        self.cell_inventory().join(component)
    }

    pub fn managed_objects(&self) -> PathBuf {
        self.build_root.join(MANAGED_OBJECTS_DIR)
    }

    /// Where the executor validates received packs and proves commit closures
    /// in throwaway repositories. On the build volume beside
    /// [`Self::managed_objects`], never in the host's shared temp directory,
    /// which another tenant can fill. The executor is its only writer, and
    /// nothing in it outlives the process that made it. A sibling of the cache
    /// rather than inside it, since the cache root holds exactly one directory
    /// per repository.
    pub fn pack_scratch(&self) -> PathBuf {
        self.build_root.join(PACK_SCRATCH_DIR)
    }

    pub fn project_caches(&self) -> PathBuf {
        self.build_root.join("project-caches")
    }

    pub fn project_cache_ownership(&self) -> PathBuf {
        self.build_root.join("project-cache-projections")
    }

    pub fn project_cache_readonly(&self) -> PathBuf {
        self.build_root.join("project-cache-ro")
    }

    pub fn project_cache_population(&self) -> PathBuf {
        self.build_root.join("project-cache-population")
    }

    pub fn dependency_catalog(&self) -> PathBuf {
        self.build_root.join(DEPENDENCY_CATALOG_DIR)
    }

    /// See [`OBJECT_MIRROR_DIR`]. On the build root beside the managed
    /// objects: everything in it is regenerable from the runner.
    pub fn object_mirror(&self) -> PathBuf {
        self.build_root.join(OBJECT_MIRROR_DIR)
    }

    /// See [`OBJECT_PLANE_DIR`]. In the home, not on the build root: the proof
    /// key is machine identity and must survive a build-root move.
    pub fn object_plane(&self) -> PathBuf {
        self.home.join(OBJECT_PLANE_DIR)
    }

    /// Where tools a project's setup builds for itself are cached machine-wide,
    /// keyed by the tool and the revision it was built from (for example the
    /// pinned `tursodb`, `scripts/ensure-tursodb.ts`).
    ///
    /// It is the executor's, not the user's: it sits beside the dependency
    /// catalog rather than in a home-directory cache, so a confined cell can be
    /// granted it without being granted anything a person or another Cairn
    /// component keeps there. `<cairn home>/tools`, in particular, holds the
    /// managed Codex the app runs unconfined.
    pub fn tool_cache(&self) -> PathBuf {
        self.build_root.join(TOOL_CACHE_DIR)
    }

    /// See [`INFERENCE_DIR`]. On the build root: a stopped server's state
    /// (an oMLX server's on-disk cache, a native runtime) is regenerable and
    /// can run to hundreds of gigabytes.
    pub fn inference_dir(&self) -> PathBuf {
        self.build_root.join(INFERENCE_DIR)
    }

    pub fn inference_adapters_dir(&self) -> PathBuf {
        self.inference_dir().join(INFERENCE_ADAPTERS_DIR)
    }

    pub fn inference_roots(&self, user_home: Option<&Path>) -> Vec<PathBuf> {
        let canonical = |path: &Path| path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
        let mut seen = Vec::new();
        let mut roots = Vec::new();
        for root in [self.inference_dir(), self.home.join(INFERENCE_DIR)]
            .into_iter()
            .chain(user_home.map(user_inference_dir))
        {
            let identity = canonical(&root);
            if !seen.contains(&identity) {
                seen.push(identity);
                roots.push(root);
            }
        }
        roots
    }

    /// The build root's [`SCRATCH_TREES_DIR`]: where node scratch replicas
    /// live, beside the scratch of the build root's cells.
    pub fn scratch_trees(&self) -> PathBuf {
        self.build_root.join(SCRATCH_TREES_DIR)
    }

    /// Every [`SCRATCH_TREES_DIR`] this executor's scratch can be under: the
    /// home's, which holds the machine authority's cells, then the build
    /// root's when that is somewhere else.
    pub fn scratch_tree_roots(&self) -> Vec<PathBuf> {
        let mut roots = vec![self.home.join(SCRATCH_TREES_DIR)];
        if self.has_separate_build_root() {
            roots.push(self.scratch_trees());
        }
        roots
    }

    /// Where the external build caches live, or `None` for a home at a
    /// filesystem root, which has nowhere to keep them.
    pub fn cache_home(&self) -> Option<&Path> {
        self.cache_home.as_deref()
    }

    /// Every directory the executor names to the processes it runs, with the
    /// variable that names it: the tool cache always, and cache home when it
    /// sits under a build root apart from the home. (The home layout's cache
    /// home is the user's home directory, which needs no naming and no
    /// creating.)
    ///
    /// The executor exports exactly this list at bootstrap and ensures exactly
    /// this list before each spawn (`cairn-exec`'s `ensure_exported_dirs`), so
    /// a directory a process is told to use cannot be named without being
    /// created. A new exported directory belongs here, never in a `set_var` of
    /// its own.
    pub fn exported_dirs(&self) -> Vec<ExportedDir> {
        let mut dirs = vec![ExportedDir {
            env: TOOL_CACHE_ENV,
            path: self.tool_cache(),
            create: self.tool_cache(),
        }];
        if let Some(cache_home) = self.cache_home().filter(|_| self.has_separate_build_root()) {
            dirs.push(ExportedDir {
                env: CACHE_HOME_ENV,
                path: cache_home.to_path_buf(),
                create: cache_home.join(CACHE_HOME_WRITABLE_DIR),
            });
        }
        dirs
    }

    /// Every directory that holds cell authorities: the machine authority
    /// first, then each project's, in directory order.
    ///
    /// A project directory never starts with a dot. Dot-entries beside the
    /// projects are Cairn's own: the machine authority, and the build
    /// service's capability-probe directory (`.compile-cache-probe`).
    ///
    /// For a caller that only looks: an inventory that cannot be listed
    /// contributes no project. One that must tell that from an empty
    /// inventory asks [`Self::listed_cell_authority_roots`].
    pub fn cell_authority_roots(&self) -> Vec<PathBuf> {
        self.listed_cell_authority_roots()
            .unwrap_or_else(|_| vec![self.machine_authority_dir()])
    }

    /// [`Self::cell_authority_roots`], failing when the cell inventory is
    /// there and cannot be listed instead of reading it as holding no project.
    /// An absent inventory holds none.
    pub fn listed_cell_authority_roots(&self) -> std::io::Result<Vec<PathBuf>> {
        let mut roots = vec![self.machine_authority_dir()];
        let projects = match std::fs::read_dir(self.cell_inventory()) {
            Ok(projects) => projects,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(roots),
            Err(error) => return Err(error),
        };
        roots.extend(
            projects
                .flatten()
                .filter(|entry| {
                    entry.path().is_dir() && !entry.file_name().to_string_lossy().starts_with('.')
                })
                .map(|entry| entry.path().join(AUTHORITY_DIR)),
        );
        Ok(roots)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attachment_scratch_paths_are_contained_and_portable() {
        let long = "a".repeat(500);
        for hostile in [
            "../../etc/passwd",
            "..",
            ".",
            "",
            "/abs/path/x.pdf",
            "C:\\Users\\x\\y.zip",
            "..\\..\\x",
            "CON",
            "nul.txt",
            "trailing. . .",
            "name with spaces & symbols?.txt",
            "caf\u{e9}.pdf",
            ".git",
            "dir/",
            long.as_str(),
        ] {
            let path = attachment_scratch_path(3, hostile);
            assert!(
                is_portable_node_scratch_path(&path),
                "{hostile:?} gave {path:?}"
            );
            let parts: Vec<_> = path.split('/').collect();
            assert_eq!(parts.len(), 2, "{hostile:?} gave {path:?}");
            assert_eq!(parts[0], "attachments");
            assert!(parts[1].starts_with("3-"), "{hostile:?} gave {path:?}");
        }
    }

    #[test]
    fn attachment_scratch_paths_keep_extension_and_ordinal() {
        assert_eq!(
            attachment_scratch_path(5, "report.pdf"),
            "attachments/5-report.pdf"
        );
        assert_eq!(
            attachment_scratch_path(2, "../../x y.zip"),
            "attachments/2-x_y.zip"
        );
        assert_eq!(attachment_scratch_path(1, ".."), "attachments/1-attachment");
        assert_eq!(attachment_scratch_path(1, "a.."), "attachments/1-a");
        assert_ne!(
            attachment_scratch_path(1, "report.pdf"),
            attachment_scratch_path(2, "report.pdf")
        );
    }

    #[test]
    fn node_scratch_addresses_are_aliases_across_native_roots() {
        let name = node_scratch_replica_name("own-id");
        for target in [
            format!("/home/bleu/.cairn-exec/tmp/{name}/tree/scripts/café.py"),
            format!("/Volumes/Other Root/{name}/tree/scripts/café.py"),
            format!(r"C:\executor\{name}\tree\scripts\café.py"),
            format!(r"D:/executor/{name}\tree/scripts\café.py"),
            format!(r"\\server\share\{name}\tree\scripts\café.py"),
        ] {
            assert_eq!(
                parse_node_scratch_target(&target, "own-id"),
                Ok(Some("scripts/café.py".into())),
                "{target}"
            );
        }
    }

    #[test]
    fn node_scratch_addresses_use_the_first_replica_tree_pair() {
        let own = node_scratch_replica_name("own-id");
        let other = node_scratch_replica_name("other-id");
        for target in [
            format!("/tmp/{other}/tree/nested/{own}/tree/file"),
            format!("/tmp/{own}/Tree/file"),
            format!("/tmp/{own}/cache.git/file"),
            "/tmp/own-id/tree/file".to_string(),
            format!("tmp/{own}/tree/file"),
            format!(r"C:tmp\{own}\tree\file"),
            format!(r"\tmp\{own}\tree\file"),
        ] {
            assert_eq!(
                parse_node_scratch_target(&target, "own-id"),
                Ok(None),
                "{target}"
            );
        }
        let nested = format!("/tmp/{own}/tree/{other}/tree/file");
        assert_eq!(
            parse_node_scratch_target(&nested, "own-id"),
            Ok(Some(format!("{other}/tree/file")))
        );
    }

    #[test]
    fn node_scratch_addresses_refuse_invalid_owned_paths() {
        let own = node_scratch_replica_name("own-id");
        let root = format!("/tmp/{own}/tree");
        for target in [
            root.clone(),
            format!("{root}/"),
            format!("{root}/file/"),
            format!("{root}/dir//file"),
            format!("{root}/dir/../file"),
            format!("{root}/./file"),
            format!("{root}/file\0"),
            format!("{root}/.GiT/config"),
            format!("{root}/git~1/config"),
            format!("{root}/script:stream"),
            format!("{root}/dir./file"),
            format!(r"{root}/dir\file"),
            format!("/tmp/../{own}/tree/file"),
            format!(r"C:\tmp\{own}\tree\NuL.txt"),
            format!(r"C:\tmp\{own}\tree\LPT².txt"),
            format!(r"\\?\C:\tmp\{own}\tree\file"),
            format!(r"\\.\pipe\{own}\tree\file"),
        ] {
            assert!(
                parse_node_scratch_target(&target, "own-id").is_err(),
                "{target:?}"
            );
        }
    }

    #[test]
    fn the_default_layout_is_the_home_layout() {
        let paths = ExecutorPaths::new("/Users/u/.cairn");
        assert_eq!(paths.build_root(), Path::new("/Users/u/.cairn"));
        assert_eq!(
            paths.scratch_tree_roots(),
            vec![PathBuf::from("/Users/u/.cairn/tmp")]
        );
        assert_eq!(paths.cache_home(), Some(Path::new("/Users/u")));
        assert_eq!(
            paths.inference_dir(),
            Path::new("/Users/u/.cairn/inference")
        );
    }

    #[test]
    fn a_build_root_moves_derived_state_and_leaves_the_machine_authority_home() {
        let paths = ExecutorPaths::new("/Users/u/.cairn").with_build_root("/Volumes/Builds/cairn");
        assert_eq!(
            paths.machine_authority_dir(),
            Path::new("/Users/u/.cairn/build-slots/.authority")
        );
        assert_eq!(
            paths.cell_inventory(),
            Path::new("/Volumes/Builds/cairn/build-slots")
        );
        assert_eq!(
            paths.managed_objects(),
            Path::new("/Volumes/Builds/cairn/managed-objects")
        );
        assert_eq!(
            paths.dependency_catalog(),
            Path::new("/Volumes/Builds/cairn/dependency-catalog")
        );
        assert_eq!(
            paths.tool_cache(),
            Path::new("/Volumes/Builds/cairn/tool-cache")
        );
        assert_eq!(
            paths.inference_dir(),
            Path::new("/Volumes/Builds/cairn/inference")
        );
        assert_eq!(
            paths.cache_home(),
            Some(Path::new("/Volumes/Builds/cairn/cache-home"))
        );
        assert_eq!(
            paths.scratch_trees(),
            Path::new("/Volumes/Builds/cairn/tmp")
        );
        assert_eq!(
            paths.scratch_tree_roots(),
            vec![
                PathBuf::from("/Users/u/.cairn/tmp"),
                PathBuf::from("/Volumes/Builds/cairn/tmp"),
            ]
        );
    }

    #[test]
    fn the_inference_roots_lead_with_the_build_roots_and_name_each_place_once() {
        let moved = ExecutorPaths::new("/Users/u/.cairn-exec").with_build_root("/Volumes/Builds/x");
        assert_eq!(
            moved.inference_roots(Some(Path::new("/Users/u"))),
            vec![
                PathBuf::from("/Volumes/Builds/x/inference"),
                PathBuf::from("/Users/u/.cairn-exec/inference"),
                PathBuf::from("/Users/u/.cairn/inference"),
            ]
        );
        let shared = ExecutorPaths::new("/Users/u/.cairn");
        assert_eq!(
            shared.inference_roots(Some(Path::new("/Users/u"))),
            vec![PathBuf::from("/Users/u/.cairn/inference")]
        );
        assert_eq!(
            shared.inference_roots(None),
            vec![PathBuf::from("/Users/u/.cairn/inference")]
        );
    }

    #[test]
    fn a_scratch_tree_name_is_fixed_length_and_kind_tagged() {
        let long = "x".repeat(4_096);
        for (kind, identity) in [
            (ScratchTreeKind::Cell, "build-slots/p/.authority/slot-1"),
            (
                ScratchTreeKind::Node,
                "a0445167-6499-499f-8aec-96ec56da3742",
            ),
            (ScratchTreeKind::Node, long.as_str()),
        ] {
            let name = scratch_tree_name(kind, identity.as_bytes());
            assert_eq!(name.len(), SCRATCH_TREE_NAME_LEN, "{name}");
            assert!(is_scratch_tree_name(kind, &name), "{name}");
            let other = match kind {
                ScratchTreeKind::Cell => ScratchTreeKind::Node,
                ScratchTreeKind::Node => ScratchTreeKind::Cell,
            };
            assert!(!is_scratch_tree_name(other, &name), "{name}");
            assert_eq!(name, scratch_tree_name(kind, identity.as_bytes()));
        }
        // The same identity under the other kind is another tree.
        assert_ne!(
            scratch_tree_name(ScratchTreeKind::Cell, b"same"),
            scratch_tree_name(ScratchTreeKind::Node, b"same")
        );
        let name = scratch_tree_name(ScratchTreeKind::Cell, b"x");
        assert!(!is_scratch_tree_name(
            ScratchTreeKind::Cell,
            &format!("{name}.discard-1-a")
        ));
        assert!(!is_scratch_tree_name(
            ScratchTreeKind::Cell,
            &name.to_uppercase()
        ));
    }

    #[test]
    fn a_node_cache_sits_beside_a_replica_tree_and_nowhere_else() {
        let replica = Path::new("/b/tmp").join(scratch_tree_name(ScratchTreeKind::Node, b"s"));
        let cell = Path::new("/b/tmp").join(scratch_tree_name(ScratchTreeKind::Cell, b"s"));
        let tree = replica.join(NODE_SCRATCH_TREE_DIR);
        assert_eq!(node_cache_dir(&tree), Some(replica.join(NODE_CACHE_DIR)));
        assert_eq!(spawn_cache_dir(&tree), replica.join(NODE_CACHE_DIR));
        // A cell's scratch, or a directory merely called `tree`, keeps its
        // cache inside itself.
        assert_eq!(node_cache_dir(&cell), None);
        assert_eq!(node_cache_dir(&cell.join(NODE_SCRATCH_TREE_DIR)), None);
        assert_eq!(spawn_cache_dir(&cell), cell.join(NODE_CACHE_DIR));
    }

    #[test]
    fn a_per_call_directory_is_named_by_its_request_and_attempt() {
        let name = per_call_dir_name("request-1", "attempt-1");
        assert_eq!(name, per_call_dir_name("request-1", "attempt-1"));
        assert_eq!(
            name.len(),
            PER_CALL_DIR_PREFIX.len() + PER_CALL_DIR_DIGEST_HEX
        );
        assert!(is_per_call_dir_name(&name), "{name}");
        assert_ne!(name, per_call_dir_name("request-1", "attempt-2"));
        // The separator keeps the two ids from sliding into each other.
        assert_ne!(per_call_dir_name("ab", "c"), per_call_dir_name("a", "bc"));
        assert!(!is_per_call_dir_name(&format!("{name}.discard-1-x")));
        assert!(!is_per_call_dir_name("pc-"));
        assert!(!is_per_call_dir_name("c0123456789a"));
    }

    #[test]
    fn a_cell_scratch_sits_beside_the_inventory_its_authority_is_in() {
        let project = Path::new("/Volumes/Builds/cairn/build-slots/cairn/.authority/slot-1088");
        let scratch = cell_scratch_dir(project).unwrap();
        assert_eq!(
            scratch.parent(),
            Some(Path::new("/Volumes/Builds/cairn/tmp"))
        );
        assert_eq!(
            scratch.file_name().unwrap().to_str().unwrap(),
            scratch_tree_name(
                ScratchTreeKind::Cell,
                b"build-slots/cairn/.authority/slot-1088"
            )
        );
        let machine = Path::new("/Users/u/.cairn/build-slots/.authority/checkout-k");
        assert_eq!(
            cell_scratch_dir(machine).unwrap().parent(),
            Some(Path::new("/Users/u/.cairn/tmp"))
        );
        // A build root that moves whole keeps every name.
        let moved = Path::new("/mnt/b/build-slots/cairn/.authority/slot-1088");
        assert_eq!(
            cell_scratch_dir(moved).unwrap().file_name(),
            scratch.file_name()
        );
        // Another project's cell of the same id is another scratch.
        let sibling = Path::new("/Volumes/Builds/cairn/build-slots/rs/.authority/slot-1088");
        assert_ne!(cell_scratch_dir(sibling).unwrap(), scratch);
        assert_eq!(
            cell_scratch_dir(Path::new("/tmp/x/.authority/slot-1")),
            None
        );
        assert_eq!(cell_scratch_dir(Path::new("/build-slots")), None);
    }

    #[test]
    fn a_marker_is_written_only_into_an_existing_root_and_read_back_trimmed() {
        let temp = tempfile::tempdir().unwrap();
        let missing = temp.path().join("unmounted");
        assert!(write_build_root_marker(&missing, "id").is_err());
        assert!(!missing.exists(), "the marker never creates the root");
        write_build_root_marker(temp.path(), "abc-123").unwrap();
        assert_eq!(read_build_root_marker(temp.path()).unwrap(), "abc-123");
    }

    #[test]
    fn a_separate_build_root_exports_its_tool_cache_and_cache_home() {
        let home = ExecutorPaths::new("/Users/u/.cairn");
        assert_eq!(
            home.exported_dirs(),
            vec![ExportedDir {
                env: TOOL_CACHE_ENV,
                path: PathBuf::from("/Users/u/.cairn/tool-cache"),
                create: PathBuf::from("/Users/u/.cairn/tool-cache"),
            }],
            "the home layout's cache home is the user's home, never exported"
        );
        let moved = home.with_build_root("/Volumes/Builds/cairn");
        assert_eq!(
            moved.exported_dirs(),
            vec![
                ExportedDir {
                    env: TOOL_CACHE_ENV,
                    path: PathBuf::from("/Volumes/Builds/cairn/tool-cache"),
                    create: PathBuf::from("/Volumes/Builds/cairn/tool-cache"),
                },
                ExportedDir {
                    env: CACHE_HOME_ENV,
                    path: PathBuf::from("/Volumes/Builds/cairn/cache-home"),
                    create: PathBuf::from("/Volumes/Builds/cairn/cache-home/.cache"),
                },
            ]
        );
    }

    #[test]
    fn an_exported_dir_is_created_under_a_build_root_only_while_its_marker_matches() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("volume");
        std::fs::create_dir(&root).unwrap();
        let declaration = BuildRootDeclaration {
            path: root.clone(),
            id: "root-id".into(),
        };
        let paths = ExecutorPaths::new(temp.path().join("home")).with_build_root(&root);
        let ensure_all = || {
            paths
                .exported_dirs()
                .iter()
                .map(|dir| ensure_exported_dir(&dir.create, Some(&declaration)))
                .collect::<Vec<_>>()
        };

        // An empty mount point: no marker, nothing written.
        for result in ensure_all() {
            result.unwrap_err();
        }
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);

        // Another drive at the same path: its marker names another root.
        write_build_root_marker(&root, "other-id").unwrap();
        for result in ensure_all() {
            result.unwrap_err();
        }
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);

        // This build root: every exported directory exists afterwards.
        write_build_root_marker(&root, "root-id").unwrap();
        for result in ensure_all() {
            result.unwrap();
        }
        for dir in paths.exported_dirs() {
            assert!(dir.path.is_dir(), "{} was not created", dir.path.display());
            assert!(
                dir.create.is_dir(),
                "{} was not created",
                dir.create.display()
            );
        }
        // Present already: nothing to do, even with the marker gone.
        std::fs::remove_file(root.join(BUILD_ROOT_MARKER)).unwrap();
        for result in ensure_all() {
            result.unwrap();
        }

        // Outside any declared build root, the home layout creates as it is.
        let home_cache = temp.path().join("home").join(TOOL_CACHE_DIR);
        ensure_exported_dir(&home_cache, Some(&declaration)).unwrap();
        ensure_exported_dir(&home_cache, None).unwrap();
        assert!(home_cache.is_dir());
    }

    #[test]
    fn authority_roots_are_the_machine_authority_then_each_project() {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("home");
        let build = temp.path().join("build");
        std::fs::create_dir_all(home.join("build-slots/.authority")).unwrap();
        // A project left in the home's inventory is not the build root's.
        std::fs::create_dir_all(home.join("build-slots/stale/.authority")).unwrap();
        std::fs::create_dir_all(build.join("build-slots/cairn/.authority")).unwrap();
        let paths = ExecutorPaths::new(&home).with_build_root(&build);
        assert_eq!(
            paths.cell_authority_roots(),
            vec![
                home.join("build-slots/.authority"),
                build.join("build-slots/cairn/.authority"),
            ]
        );
    }
}
