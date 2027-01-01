use std::path::{Path, PathBuf};

use crate::runtime::BUILD_SLOTS_DIR;

pub const CONTAINED_CHECKOUT_ROOT: &str = "/work/managed-checkouts";

pub const AUTHORITY_DIR: &str = ".authority";
pub const MANAGED_OBJECTS_DIR: &str = "managed-objects";
pub const PACK_SCRATCH_DIR: &str = "pack-scratch";
pub const DEPENDENCY_CATALOG_DIR: &str = "dependency-catalog";
pub const OBJECT_MIRROR_DIR: &str = "object-mirror";
pub const OBJECT_PLANE_DIR: &str = "object-plane";
pub const TOOL_CACHE_DIR: &str = "tool-cache";
pub const INFERENCE_DIR: &str = "inference";
pub const INFERENCE_DIR_ENV: &str = "CAIRN_INFERENCE_DIR";
pub const INFERENCE_RUN_DIR: &str = "run";
pub const INFERENCE_ADAPTERS_DIR: &str = "adapters";
pub const INFERENCE_ARTIFACTS_DIR: &str = "artifacts";
pub const INFERENCE_SOURCES_DIR: &str = "sources";
pub const INFERENCE_COORDINATED_SOURCES_DIR: &str = "coordinated";
pub const INFERENCE_SOURCE_RETENTION_LOCK: &str = ".retention.lock";
pub const INFERENCE_SOURCE_REFS_DIR: &str = ".refs";

// WHY: A peer reached over ssh never receives INFERENCE_DIR_ENV from the head, so its
// scripts still keep their state here.
pub fn user_inference_dir(user_home: &Path) -> PathBuf {
    user_home.join(".cairn").join(INFERENCE_DIR)
}

pub const TOOL_CACHE_ENV: &str = "CAIRN_TOOL_CACHE";
// WHY: A unix socket bound under $TMPDIR must fit sockaddr_un.sun_path (108 bytes on
// Linux, 104 on macOS, NUL included), so this name and the ones beneath it stay short
// and fixed-length. A short alias would not help: tmux resolves its socket directory
// to the real path.
pub const SCRATCH_TREES_DIR: &str = "tmp";
pub const NODE_SCRATCH_TREE_DIR: &str = "tree";
pub const NODE_CACHE_DIR: &str = "xdg-cache";
pub const XDG_CACHE_HOME_ENV: &str = "XDG_CACHE_HOME";
pub const CLANG_MODULE_CACHE_ENV: &str = "CLANG_MODULE_CACHE_PATH";

// WHY: Apple's clang caches modules under the account's DARWIN_USER_CACHE_DIR, which
// XDG_CACHE_HOME does not move and where no fence grants clang's directory.
pub fn spawn_cache_env(cache: &Path) -> [(&'static str, PathBuf); 2] {
    [
        (XDG_CACHE_HOME_ENV, cache.to_path_buf()),
        (
            CLANG_MODULE_CACHE_ENV,
            cache.join("clang").join("ModuleCache"),
        ),
    ]
}

pub fn node_cache_dir(tree: &Path) -> Option<PathBuf> {
    let replica = tree.parent()?;
    let is_replica = tree.file_name()? == NODE_SCRATCH_TREE_DIR
        && replica
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| is_scratch_tree_name(ScratchTreeKind::Node, name));
    is_replica.then(|| replica.join(NODE_CACHE_DIR))
}

pub fn spawn_cache_dir(temp_dir: &Path) -> PathBuf {
    node_cache_dir(temp_dir).unwrap_or_else(|| temp_dir.join(NODE_CACHE_DIR))
}
pub const SCRATCH_TREE_DIGEST_HEX: usize = 11;
pub const SCRATCH_TREE_NAME_LEN: usize = 1 + SCRATCH_TREE_DIGEST_HEX;

// WHY: Kinds are told apart by name, never by contents: a cell's scratch is tenant
// space, and a tenant may write a replica's `state.json` into it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScratchTreeKind {
    Cell,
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

pub fn is_scratch_tree_name(kind: ScratchTreeKind, name: &str) -> bool {
    name.len() == SCRATCH_TREE_NAME_LEN
        && name.starts_with(kind.letter())
        && name[1..]
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn node_scratch_replica_name(scratch_id: &str) -> String {
    scratch_tree_name(ScratchTreeKind::Node, scratch_id.as_bytes())
}

// WHY: `scratch_id` must come from authenticated ownership, never from the path. The
// prefix locates no filesystem, so a fabricated one can only address the caller's own
// scratch. Callers must not fall back to writing a refused address as a host path.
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

// WHY: Scratch travels between platforms, so Windows device names, streams and
// trailing aliases are refused everywhere. `git~1` is the 8.3 alias of `.git`.
pub fn is_portable_node_scratch_path(path: &str) -> bool {
    path.split('/').all(|part| {
        is_portable_scratch_component(part)
            && !part.eq_ignore_ascii_case(".git")
            && !part.eq_ignore_ascii_case("git~1")
    })
}

const ATTACHMENT_SCRATCH_DIR: &str = "attachments";
const ATTACHMENT_NAME_MAX_CHARS: usize = 120;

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

pub const PER_CALL_DIR_PREFIX: &str = "pc-";
pub const PER_CALL_DIR_DIGEST_HEX: usize = 12;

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

pub fn is_per_call_dir_name(name: &str) -> bool {
    name.strip_prefix(PER_CALL_DIR_PREFIX)
        .is_some_and(|digest| {
            digest.len() == PER_CALL_DIR_DIGEST_HEX
                && digest
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        })
}
pub const CACHE_HOME_DIR: &str = "cache-home";
pub const CACHE_HOME_WRITABLE_DIR: &str = ".cache";
// WHY: These names are also spelled by scripts/cache-wrapper.sh (`sccache`) and
// scripts/lib/pinned-download.ts (`cairn-assets`); a fence grants exactly these
// leaves.
pub const SHARED_CACHE_LEAVES: [&str; 2] = ["sccache", ASSET_CACHE_LEAF];
pub const ASSET_CACHE_LEAF: &str = "cairn-assets";

pub fn shared_cache_dirs(cache_home: &Path) -> Vec<PathBuf> {
    SHARED_CACHE_LEAVES
        .iter()
        .map(|leaf| cache_home.join(CACHE_HOME_WRITABLE_DIR).join(leaf))
        .collect()
}
pub const CACHE_HOME_ENV: &str = "CAIRN_CACHE_HOME";
pub const BUILD_ROOT_MARKER: &str = ".cairn-build-root";
pub const BUILD_ROOT_ENV: &str = "CAIRN_EXECUTOR_BUILD_ROOT";
pub const BUILD_ROOT_ID_ENV: &str = "CAIRN_EXECUTOR_BUILD_ROOT_ID";
pub const LAUNCHING_PARENT_PID_ENV: &str = "CAIRN_EXECUTOR_PARENT_PID";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BuildRootDeclaration {
    pub path: PathBuf,
    pub id: String,
}

impl BuildRootDeclaration {
    pub fn from_env() -> Option<Self> {
        let path = std::env::var_os(BUILD_ROOT_ENV)?;
        let id = std::env::var(BUILD_ROOT_ID_ENV).ok()?;
        (!path.is_empty() && !id.trim().is_empty()).then(|| Self {
            path: PathBuf::from(path),
            id: id.trim().to_string(),
        })
    }

    pub fn launch_env(&self) -> [(&'static str, std::ffi::OsString); 2] {
        [
            (BUILD_ROOT_ENV, self.path.clone().into_os_string()),
            (BUILD_ROOT_ID_ENV, self.id.clone().into()),
        ]
    }

    pub fn cache_home(&self) -> PathBuf {
        self.path.join(CACHE_HOME_DIR)
    }
}

pub fn read_build_root_marker(root: &Path) -> std::io::Result<String> {
    std::fs::read_to_string(root.join(BUILD_ROOT_MARKER)).map(|id| id.trim().to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedDir {
    pub env: &'static str,
    pub path: PathBuf,
    // WHY: This is the part a fence grants. Linux landlock ignores a path it cannot
    // open, so it must exist before the policy is built.
    pub create: PathBuf,
}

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

pub fn write_build_root_marker(root: &Path, id: &str) -> std::io::Result<()> {
    if !root.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("build root {} is not a directory", root.display()),
        ));
    }
    std::fs::write(root.join(BUILD_ROOT_MARKER), format!("{id}\n"))
}

pub fn machine_authority_dir(home: &Path) -> PathBuf {
    home.join(BUILD_SLOTS_DIR).join(AUTHORITY_DIR)
}

pub fn colocated_owner_path(home: &Path) -> PathBuf {
    machine_authority_dir(home).join("colocated-executor-owner.json")
}

pub const BUILD_ROOT_LIFECYCLE_FILE: &str = "build-root-lifecycle.json";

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
    pub fn new(home: impl Into<PathBuf>) -> Self {
        let home = home.into();
        Self {
            cache_home: home.parent().map(Path::to_path_buf),
            build_root: home.clone(),
            home,
        }
    }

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

    pub fn has_separate_build_root(&self) -> bool {
        self.build_root != self.home
    }

    pub fn machine_authority_dir(&self) -> PathBuf {
        machine_authority_dir(&self.home)
    }

    pub fn cell_inventory(&self) -> PathBuf {
        self.build_root.join(BUILD_SLOTS_DIR)
    }

    pub fn project_cell_root(&self, component: &str) -> PathBuf {
        self.cell_inventory().join(component)
    }

    pub fn managed_objects(&self) -> PathBuf {
        self.build_root.join(MANAGED_OBJECTS_DIR)
    }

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

    pub fn object_mirror(&self) -> PathBuf {
        self.build_root.join(OBJECT_MIRROR_DIR)
    }

    pub fn object_plane(&self) -> PathBuf {
        self.home.join(OBJECT_PLANE_DIR)
    }

    // WHY: Kept apart from `<cairn home>/tools`, which holds the managed Codex the app
    // runs unconfined: a confined cell may write this directory.
    pub fn tool_cache(&self) -> PathBuf {
        self.build_root.join(TOOL_CACHE_DIR)
    }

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

    pub fn scratch_trees(&self) -> PathBuf {
        self.build_root.join(SCRATCH_TREES_DIR)
    }

    pub fn scratch_tree_roots(&self) -> Vec<PathBuf> {
        let mut roots = vec![self.home.join(SCRATCH_TREES_DIR)];
        if self.has_separate_build_root() {
            roots.push(self.scratch_trees());
        }
        roots
    }

    pub fn cache_home(&self) -> Option<&Path> {
        self.cache_home.as_deref()
    }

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

    pub fn cell_authority_roots(&self) -> Vec<PathBuf> {
        self.listed_cell_authority_roots()
            .unwrap_or_else(|_| vec![self.machine_authority_dir()])
    }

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
                // WHY: Dot-entries beside the projects are Cairn's own: the machine
                // authority and the build service's `.compile-cache-probe`.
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
        let moved = Path::new("/mnt/b/build-slots/cairn/.authority/slot-1088");
        assert_eq!(
            cell_scratch_dir(moved).unwrap().file_name(),
            scratch.file_name()
        );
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

        for result in ensure_all() {
            result.unwrap_err();
        }
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);

        write_build_root_marker(&root, "other-id").unwrap();
        for result in ensure_all() {
            result.unwrap_err();
        }
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);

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
        std::fs::remove_file(root.join(BUILD_ROOT_MARKER)).unwrap();
        for result in ensure_all() {
            result.unwrap();
        }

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
