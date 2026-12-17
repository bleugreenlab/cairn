use std::path::{Component, Path, PathBuf};

use crate::write_refusal::{absolute_paths_in, resolve_through_existing_ancestor};

pub fn is_scratch_root_write(path: &Path) -> bool {
    is_under_root(path, &cairn_common::scratch::scratch_root())
}

// WHY: matched by structure because the denied write may have run on an executor whose Cairn home
// this process does not know.
pub fn scratch_root_containing(path: &Path) -> Option<PathBuf> {
    let local = cairn_common::scratch::scratch_root();
    if is_under_root(path, &local) {
        return Some(local);
    }
    if !path.is_absolute() {
        return None;
    }
    lexically_normal(path)
        .ancestors()
        .find(|ancestor| {
            ancestor.file_name() == Some(std::ffi::OsStr::new(SCRATCH_DIR))
                && ancestor.parent().is_some_and(|cairn_home| {
                    cairn_home
                        .file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(is_cairn_home_name)
                        && cairn_home.parent().is_some_and(is_user_home)
                })
        })
        .map(Path::to_path_buf)
}

pub(crate) fn is_user_home(dir: &Path) -> bool {
    if crate::home_dir().is_some_and(|home| home == dir) {
        return true;
    }
    let parts: Vec<_> = dir.components().collect();
    match parts.as_slice() {
        [Component::RootDir, Component::Normal(base), Component::Normal(_)] => {
            *base == "Users" || *base == "home"
        }
        _ => dir == Path::new("/root") || dir == Path::new("/var/root"),
    }
}

const SCRATCH_DIR: &str = "scratch";

pub(crate) fn is_cairn_home_name(name: &str) -> bool {
    name == ".cairn" || name.starts_with(".cairn-")
}

fn is_under_root(path: &Path, root: &Path) -> bool {
    if !path.is_absolute() {
        return false;
    }
    let path = lexically_normal(path);
    let root = lexically_normal(root);
    path.starts_with(&root)
        || resolve_through_existing_ancestor(&path)
            .starts_with(resolve_through_existing_ancestor(&root))
}

pub(crate) fn lexically_normal(path: &Path) -> PathBuf {
    let mut normal = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normal.pop();
            }
            other => normal.push(other.as_os_str()),
        }
    }
    normal
}

pub fn reported_scratch_root_write(line: &str) -> Option<PathBuf> {
    absolute_paths_in(line).find(|path| scratch_root_containing(path).is_some())
}

pub fn scratch_root_refusal(path: &Path) -> String {
    format!(
        "Cairn refused this write: `{path}` is inside Cairn's scratch root (`{root}`), which \
         holds Cairn's own per-process bookkeeping (prompt files, terminal logs, dependency \
         links) and is removed when the node ends. No permission grant opens it. Put working \
         data under `$TMPDIR` instead: it is this node's scratch, follows the node to whichever \
         machine runs its work, and is kept until the issue resolves or the thread closes, up \
         to the project's `scratch.ceilingMiB`. Data larger than that is a build-root or \
         external-volume question for the operator.",
        path = path.display(),
        root = scratch_root_containing(path)
            .unwrap_or_else(cairn_common::scratch::scratch_root)
            .display(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_root_and_everything_beneath_it_match() {
        let root = Path::new("/home/x/.cairn/scratch");
        for path in [
            "/home/x/.cairn/scratch",
            "/home/x/.cairn/scratch/triome-45-measure",
            "/home/x/.cairn/scratch/./sibling",
            "/home/x/.cairn/other/../scratch/sibling",
        ] {
            assert!(is_under_root(Path::new(path), root), "{path}");
        }
    }

    #[test]
    fn paths_outside_the_root_do_not_match() {
        let root = Path::new("/home/x/.cairn/scratch");
        for path in [
            "/home/x/.cairn",
            "/home/x/.cairn/scratch-other/x",
            "/home/x/.cairn/scratch/../tmp/x",
        ] {
            assert!(!is_under_root(Path::new(path), root), "{path}");
        }
    }

    #[test]
    fn a_root_reached_through_a_link_matches_either_spelling() {
        let base = tempfile::tempdir().unwrap();
        let real = base.path().join("real");
        let root = real.join("scratch");
        std::fs::create_dir_all(&root).unwrap();
        let alias = base.path().join("alias");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        #[cfg(not(unix))]
        return;

        assert!(is_under_root(&alias.join("scratch/sibling"), &root));
        assert!(is_under_root(&root.join("sibling"), &alias.join("scratch")));
        assert!(!is_under_root(&alias.join("elsewhere"), &root));
    }

    #[test]
    fn another_cairn_homes_scratch_root_is_matched_by_structure() {
        for (path, root) in [
            ("/home/dev/.cairn/scratch/lab", "/home/dev/.cairn/scratch"),
            (
                "/home/dev/.cairn-executor/scratch/a/b",
                "/home/dev/.cairn-executor/scratch",
            ),
            (
                "/Users/u/.cairn-dev-k1/scratch",
                "/Users/u/.cairn-dev-k1/scratch",
            ),
        ] {
            assert_eq!(
                scratch_root_containing(Path::new(path)),
                Some(PathBuf::from(root)),
                "{path}"
            );
        }
        for path in [
            "/home/dev/.cairnrc/scratch/x",
            "/home/dev/project/scratch/x",
            "/home/dev/.cairn/tmp/n1/tree/x",
            "/home/dev/.cairn/scratch-old/x",
            "/Users/u/projects/app/.cairn/scratch/x",
        ] {
            assert_eq!(scratch_root_containing(Path::new(path)), None, "{path}");
        }
        let line = "mkdir: cannot create directory '/home/dev/.cairn-executor/scratch/x': Permission denied";
        assert_eq!(
            reported_scratch_root_write(line),
            Some(PathBuf::from("/home/dev/.cairn-executor/scratch/x"))
        );
    }

    #[test]
    fn a_reported_linux_denial_line_names_its_scratch_path() {
        let root = cairn_common::scratch::scratch_root();
        let line = format!(
            "mkdir: cannot create directory '{}': Permission denied",
            root.join("x").display()
        );
        assert_eq!(reported_scratch_root_write(&line), Some(root.join("x")));
        assert_eq!(
            reported_scratch_root_write(
                "mkdir: cannot create directory '/tmp/x': Permission denied"
            ),
            None
        );
    }
}
