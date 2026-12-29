use std::path::{Component, Path, PathBuf};

use cairn_common::path_suffix::ends_in_path;

const FILE_URI_SCHEME: &str = "file:";

const MAX_PATH_SUGGESTIONS: usize = 5;

const MAX_PATH_CANDIDATES: usize = 64;

const SUGGEST_WALK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedFileTarget {
    uri: String,
    pub relative_path: String,
    pub full_path: PathBuf,
}

pub fn resolve_logical_file_target(target: &str) -> Result<ResolvedFileTarget, String> {
    let (uri, relative_path) = match classify_file_target(target)? {
        FileTargetKind::Root => (FILE_URI_SCHEME.to_string(), String::new()),
        FileTargetKind::Relative(relative_path) => {
            if Path::new(&relative_path)
                .components()
                .any(|component| component == Component::ParentDir)
            {
                return Err(format!("Path escapes the logical project root: {target}"));
            }
            (format!("{FILE_URI_SCHEME}{relative_path}"), relative_path)
        }
        FileTargetKind::Absolute(_) => {
            return Err(format!(
                "Absolute host path is not a logical project target: {target}"
            ))
        }
    };
    Ok(ResolvedFileTarget {
        uri,
        full_path: PathBuf::from(&relative_path),
        relative_path,
    })
}

enum FileTargetKind {
    Root,
    Relative(String),
    Absolute(PathBuf),
}

fn invalid_file_target_message(target: &str) -> String {
    format!(
        "Invalid file target '{target}': expected file: (logical project root), file:relative/path, or file:/absolute/path"
    )
}

fn logical_root_only_message(target: &str) -> String {
    format!("change must use a repository-relative logical path like file:src/x (got '{target}')")
}

fn legacy_tilde_message(target: &str) -> String {
    format!(
        "the file:~ convention was removed; use bare file: for the logical project root or file:<relative/path> for a repository file (got '{target}')"
    )
}

fn normalize_relative_components(path: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    for component in Path::new(path).components() {
        match component {
            Component::Normal(part) => parts.push(part.to_string_lossy().to_string()),
            Component::ParentDir => parts.push("..".to_string()),
            Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
        }
    }

    parts.join("/")
}

fn classify_file_target(target: &str) -> Result<FileTargetKind, String> {
    let rest = target
        .strip_prefix(FILE_URI_SCHEME)
        .ok_or_else(|| invalid_file_target_message(target))?;
    if rest.is_empty() {
        return Ok(FileTargetKind::Root);
    }
    if rest.starts_with('/') {
        return Ok(FileTargetKind::Absolute(PathBuf::from(rest)));
    }
    if rest == "~" || rest.starts_with("~/") {
        return Err(legacy_tilde_message(target));
    }
    let normalized = normalize_relative_components(rest);
    if normalized.is_empty() {
        Ok(FileTargetKind::Root)
    } else {
        Ok(FileTargetKind::Relative(normalized))
    }
}

pub fn normalize_file_uri(target: &str) -> Result<String, String> {
    match classify_file_target(target)? {
        FileTargetKind::Root => Ok(FILE_URI_SCHEME.to_string()),
        FileTargetKind::Relative(rel) => Ok(format!("{FILE_URI_SCHEME}{rel}")),
        FileTargetKind::Absolute(_) => Err(logical_root_only_message(target)),
    }
}

pub const UNIQUE_SUFFIX_LINE: &str = "The one file whose path ends in it: file:";

// WHY: The read batch recognizes missing-path refusals by this prefix.
pub const MISSING_PATH: &str = "Entered path does not exist";

fn resolve_file_target_internal(
    root_path: &Path,
    target: &str,
    create_missing_dirs: bool,
    require_exists: bool,
    allow_absolute: bool,
) -> Result<ResolvedFileTarget, String> {
    let (uri, relative_path, joined_path) = match classify_file_target(target)? {
        FileTargetKind::Root => (
            FILE_URI_SCHEME.to_string(),
            String::new(),
            root_path.to_path_buf(),
        ),
        FileTargetKind::Relative(rel) => {
            let uri = format!("{FILE_URI_SCHEME}{rel}");
            let joined = root_path.join(&rel);
            (uri, rel, joined)
        }
        FileTargetKind::Absolute(abs) => {
            if !allow_absolute {
                return Err(logical_root_only_message(target));
            }
            let uri = format!("{FILE_URI_SCHEME}{}", abs.display());
            (uri, abs.display().to_string(), abs)
        }
    };

    let root_canonical = root_path
        .canonicalize()
        .map_err(|e| format!("Failed to resolve logical project root: {e}"))?;

    if require_exists {
        match joined_path.try_exists() {
            Ok(true) => {}
            Ok(false) => {
                return Err(format!(
                    "{MISSING_PATH}: {uri}{}",
                    did_you_mean_block(root_path, &uri)
                ))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotADirectory => {
                return Err(format!(
                    "{MISSING_PATH}: {uri}{}",
                    did_you_mean_block(root_path, &uri)
                ));
            }
            Err(error) => return Err(format!("Failed to check file path: {error}")),
        }
    }

    let full_path = if joined_path.exists() {
        let canonical = joined_path
            .canonicalize()
            .map_err(|e| format!("Failed to resolve path: {e}"))?;

        if !allow_absolute && !canonical.starts_with(&root_canonical) {
            return Err(format!("Path escapes the logical project root: {uri}"));
        }

        canonical
    } else {
        let parent = joined_path
            .parent()
            .ok_or_else(|| "Invalid file path: no parent directory".to_string())?;

        if create_missing_dirs && !parent.exists() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Failed to create parent directories: {e}"))?;
        }

        let existing_ancestor = parent
            .ancestors()
            .find(|ancestor| ancestor.exists())
            .ok_or_else(|| "No existing ancestor directory found".to_string())?;

        let canonical_ancestor = existing_ancestor
            .canonicalize()
            .map_err(|e| format!("Failed to resolve ancestor path: {e}"))?;

        if !allow_absolute && !canonical_ancestor.starts_with(&root_canonical) {
            return Err(format!("Path escapes the logical project root: {uri}"));
        }

        joined_path
    };

    Ok(ResolvedFileTarget {
        uri,
        relative_path,
        full_path,
    })
}

fn suggest_similar_paths(root_path: &Path, missing_uri: &str) -> Vec<String> {
    let entered = missing_uri
        .strip_prefix(FILE_URI_SCHEME)
        .unwrap_or(missing_uri);
    let target_name = match Path::new(entered)
        .file_name()
        .and_then(|name| name.to_str())
    {
        Some(name) if !name.is_empty() => name.to_string(),
        _ => return Vec::new(),
    };

    let walker = ignore::WalkBuilder::new(root_path)
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .build();

    let guard = std::cell::OnceCell::new();
    let deadline = std::time::Instant::now() + SUGGEST_WALK_TIMEOUT;
    let mut candidates: Vec<String> = Vec::new();
    for entry in walker {
        if std::time::Instant::now() > deadline {
            break;
        }
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        if entry.file_type().is_none_or(|ft| ft.is_dir()) {
            continue;
        }
        if entry.file_name().to_str() != Some(target_name.as_str()) {
            continue;
        }
        let path = entry.path();
        if guard
            .get_or_init(cairn_sandbox::read_guard::ReadGuard::for_this_machine)
            .refusal(path)
            .is_some()
        {
            continue;
        }
        let relative = path.strip_prefix(root_path).unwrap_or(path);
        candidates.push(relative.to_string_lossy().replace('\\', "/"));
        if candidates.len() >= MAX_PATH_CANDIDATES {
            break;
        }
    }

    candidates.sort_by_key(|rel| {
        let is_suffix = rel == entered || ends_in_path(rel, entered);
        (!is_suffix, rel.matches('/').count(), rel.len())
    });
    candidates.truncate(MAX_PATH_SUGGESTIONS);
    candidates
        .into_iter()
        .map(|rel| format!("{FILE_URI_SCHEME}{rel}"))
        .collect()
}

pub fn did_you_mean_block(root_path: &Path, missing_uri: &str) -> String {
    let entered = missing_uri
        .strip_prefix(FILE_URI_SCHEME)
        .unwrap_or(missing_uri);
    let suggestions = suggest_similar_paths(root_path, missing_uri);
    let mut suffixes = suggestions
        .iter()
        .filter_map(|uri| uri.strip_prefix(FILE_URI_SCHEME))
        .filter(|path| ends_in_path(path, entered));
    if let (Some(path), None) = (suffixes.next(), suffixes.next()) {
        return format!("\n{UNIQUE_SUFFIX_LINE}{path}");
    }
    if suggestions.is_empty() {
        return String::new();
    }
    let mut block = String::from("\nDid you mean:");
    for suggestion in suggestions {
        block.push_str("\n  ");
        block.push_str(&suggestion);
    }
    block
}

pub fn validate_file_path(root_path: &Path, file_uri: &str) -> Result<ResolvedFileTarget, String> {
    resolve_file_target_internal(root_path, file_uri, true, false, false)
}

pub fn validate_read_path(root_path: &Path, file_uri: &str) -> Result<ResolvedFileTarget, String> {
    resolve_file_target_internal(root_path, file_uri, false, true, true)
}

pub fn target_crosses_logical_root(target: &str) -> Result<bool, String> {
    match classify_file_target(target)? {
        FileTargetKind::Root => Ok(false),
        FileTargetKind::Absolute(_) => Ok(true),
        FileTargetKind::Relative(relative) => Ok(Path::new(&relative)
            .components()
            .any(|component| component == Component::ParentDir)),
    }
}

// WHY: The denylist must run before any existence check to avoid leaking denied path existence.
pub fn resolve_file_path_lenient(root_path: &Path, target: &str) -> Result<PathBuf, String> {
    resolve_file_target_internal(root_path, target, false, false, true).map(|t| t.full_path)
}

pub fn normalize_change_target(target: &str, allow_escape: bool) -> Result<String, String> {
    match classify_file_target(target)? {
        FileTargetKind::Root => Ok(FILE_URI_SCHEME.to_string()),
        FileTargetKind::Relative(rel) => Ok(format!("{FILE_URI_SCHEME}{rel}")),
        FileTargetKind::Absolute(abs) => {
            if allow_escape {
                Ok(format!("{FILE_URI_SCHEME}{}", abs.display()))
            } else {
                Err(logical_root_only_message(target))
            }
        }
    }
}

pub fn resolve_change_target(
    root_path: &Path,
    file_uri: &str,
    allow_escape: bool,
) -> Result<PathBuf, String> {
    resolve_file_target_internal(root_path, file_uri, false, false, allow_escape)
        .map(|target| target.full_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn read_beneath_a_regular_file_is_a_missing_path() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "").unwrap();
        let error = validate_read_path(dir.path(), "file:a.rs/child.rs").unwrap_err();
        assert!(error.starts_with(MISSING_PATH), "{error}");
    }

    #[test]
    fn logical_targets_are_normalized_without_a_filesystem_root() {
        for (target, expected) in [
            ("file:", ""),
            ("file:.", ""),
            ("file:src/lib.rs", "src/lib.rs"),
        ] {
            assert_eq!(
                resolve_logical_file_target(target).unwrap().relative_path,
                expected
            );
        }

        for invalid in [
            "file:../outside",
            "file:src/./nested/../lib.rs",
            "file:/absolute/path",
        ] {
            assert!(resolve_logical_file_target(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn test_legacy_tilde_targets_are_rejected() {
        for legacy in ["file:~", "file:~/src/lib.rs"] {
            normalize_file_uri(legacy).unwrap_err();
        }
    }

    #[test]
    fn logical_crossing_classifier_is_lexical_and_fail_closed() {
        assert!(!target_crosses_logical_root("file:").unwrap());
        assert!(!target_crosses_logical_root("file:src/lib.rs").unwrap());
        assert!(target_crosses_logical_root("file:../outside").unwrap());
        assert!(target_crosses_logical_root("file:/etc/hosts").unwrap());
        assert!(target_crosses_logical_root("not-a-file-target").is_err());
    }

    #[test]
    fn test_validate_read_path_resolves_root() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();

        let root = validate_read_path(worktree, "file:").unwrap();
        assert_eq!(root.uri, "file:");
        assert_eq!(root.relative_path, "");
        assert_eq!(root.full_path, worktree.canonicalize().unwrap());
    }

    #[test]
    fn test_validate_read_path_resolves_absolute_global() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();
        let outside = tempdir().unwrap();
        let global = outside.path().join("global.txt");
        std::fs::write(&global, "global").unwrap();

        let uri = format!("file:{}", global.display());
        let result = validate_read_path(worktree, &uri).unwrap();
        assert_eq!(result.full_path, global.canonicalize().unwrap());
    }

    #[test]
    fn test_validate_read_path_allows_parent_escape() {
        let temp = tempdir().unwrap();
        let worktree = temp.path().join("wt");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::write(temp.path().join("outside.txt"), "content").unwrap();

        let result = validate_read_path(&worktree, "file:../outside.txt").unwrap();
        assert!(result.full_path.ends_with("outside.txt"));
    }

    #[test]
    fn test_suggest_similar_paths_ranks_suffix_match_first() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();
        std::fs::create_dir_all(worktree.join("a/turso_migrations")).unwrap();
        std::fs::create_dir_all(worktree.join("unrelated")).unwrap();
        std::fs::write(worktree.join("a/turso_migrations/0007.sql"), "x").unwrap();
        std::fs::write(worktree.join("unrelated/0007.sql"), "x").unwrap();

        let suggestions = suggest_similar_paths(worktree, "file:turso_migrations/0007.sql");
        assert_eq!(
            suggestions.first().map(String::as_str),
            Some("file:a/turso_migrations/0007.sql"),
            "the path-suffix match should rank first, got: {suggestions:?}"
        );
        assert!(suggestions.contains(&"file:unrelated/0007.sql".to_string()));
    }

    #[test]
    fn test_suggest_similar_paths_returns_empty_when_no_basename_match() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();
        std::fs::write(worktree.join("present.txt"), "x").unwrap();

        assert!(suggest_similar_paths(worktree, "file:absent.txt").is_empty());
    }

    #[test]
    fn test_validate_read_path_nonexistent_suggests_correct_path() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();
        std::fs::create_dir_all(worktree.join("src-tauri/turso_migrations")).unwrap();
        std::fs::write(
            worktree.join("src-tauri/turso_migrations/0007_add_uri.sql"),
            "sql",
        )
        .unwrap();

        let err =
            validate_read_path(worktree, "file:turso_migrations/0007_add_uri.sql").unwrap_err();
        assert!(
            err.contains(&format!(
                "{UNIQUE_SUFFIX_LINE}src-tauri/turso_migrations/0007_add_uri.sql"
            )),
            "got: {err}"
        );

        std::fs::create_dir_all(worktree.join("other/turso_migrations")).unwrap();
        std::fs::write(
            worktree.join("other/turso_migrations/0007_add_uri.sql"),
            "sql",
        )
        .unwrap();
        let err =
            validate_read_path(worktree, "file:turso_migrations/0007_add_uri.sql").unwrap_err();
        assert!(err.contains("Did you mean:"), "got: {err}");
        assert!(!err.contains(UNIQUE_SUFFIX_LINE), "got: {err}");
    }

    #[test]
    fn test_validate_file_path_returns_canonical_uri_and_relative_path() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();
        std::fs::create_dir_all(worktree.join("src/lib")).unwrap();
        std::fs::write(worktree.join("src/lib/mod.rs"), "content").unwrap();

        let result = validate_file_path(worktree, "file:src/lib/mod.rs").unwrap();
        assert_eq!(result.uri, "file:src/lib/mod.rs");
        assert_eq!(result.relative_path, "src/lib/mod.rs");
        assert!(result.full_path.ends_with("src/lib/mod.rs"));
    }

    #[test]
    fn test_validate_file_path_creates_parent_dirs_for_new_file() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();

        let result = validate_file_path(worktree, "file:new/nested/dir/file.txt").unwrap();
        assert_eq!(result.uri, "file:new/nested/dir/file.txt");
        assert_eq!(result.relative_path, "new/nested/dir/file.txt");
        assert!(worktree.join("new/nested/dir").exists());
    }

    #[test]
    fn test_validate_file_path_blocks_relative_traversal() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();

        let result = validate_file_path(worktree, "file:src/../../outside.txt");
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_file_path_rejects_absolute() {
        let temp = tempdir().unwrap();
        let worktree = temp.path();

        let result = validate_file_path(worktree, "file:/tmp/outside.txt");
        assert!(result.is_err());
    }
}
